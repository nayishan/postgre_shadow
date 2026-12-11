/*-------------------------------------------------------------------------
 *
 * umbra.c
 *	  Umbra storage manager.
 *
 * This file owns the smgr implementation boundary for Umbra.  Ordinary
 * relation fork operations are serviced by Umbra's md-style physical segment
 * file layer in umfile.c.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/storage/smgr/umbra.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <limits.h>

#include "access/xlogutils.h"
#include "miscadmin.h"
#include "storage/aio.h"
#include "storage/map.h"
#include "storage/smgr.h"
#include "storage/um_defs.h"
#include "storage/umfile.h"
#include "storage/ummap.h"
#include "storage/umbra.h"
#include "utils/memutils.h"

typedef struct UmbraSmgrRelationState
{
	/*
	 * State stored in SMgrRelationData.smgr_private.
	 *
	 * Umbra owns this state for the lifetime of the SMgrRelation handle.
	 * umfile.c owns the physical segment descriptors below this context.
	 */
	UmbraFileContext *filectx;
	bool		uses_three_buckets;
} UmbraSmgrRelationState;

static UmbraFileContext *um_get_filectx(SMgrRelation reln);
static bool um_uses_three_buckets(SMgrRelation reln, ForkNumber forknum);
static bool um_uses_selector_slots(SMgrRelation reln, ForkNumber forknum);
static BlockNumber um_active_pblk(SMgrRelation reln, ForkNumber forknum,
							 BlockNumber logical_block, uint8 *active_slot);
static BlockNumber um_three_bucket_nblocks(SMgrRelation reln,
									ForkNumber forknum);
static void um_ensure_three_bucket_capacity(SMgrRelation reln,
										 ForkNumber forknum,
										 BlockNumber physical_capacity,
										 bool skipFsync);
static void um_reset_selector_range(SMgrRelation reln,
									ForkNumber forknum,
									BlockNumber first_block,
									BlockNumber nblocks,
									bool skipFsync);
static void um_ensure_selector_pages(SMgrRelation reln,
								 ForkNumber forknum, BlockNumber first_block,
								 BlockNumber nblocks,
								 bool skipFsync);
static bool um_resolve_slot_physical_block(SMgrRelation reln,
										   ForkNumber forknum,
										   BlockNumber logical_block,
										   uint8 slot,
										   BlockNumber *physical_block);

void
uminit(void)
{
	umfile_init();
}

void
umopen(SMgrRelation reln)
{
	UmbraSmgrRelationState *state = reln->smgr_private;

	/*
	 * smgropen() enters its hash table before invoking this callback.  Make
	 * initialization retryable in case an allocation ERROR is caught by the
	 * caller and leaves that SMgrRelation entry in place.
	 */
	if (state == NULL)
	{
		state = MemoryContextAllocZero(TopMemoryContext,
									   sizeof(UmbraSmgrRelationState));
		reln->smgr_private = state;
	}

	if (state->filectx == NULL)
	{
		state->filectx = umfile_open(reln->smgr_rlocator);
		/* An existing INIT fork identifies an unlogged relation after reopen. */
		state->uses_three_buckets =
			!RelFileLocatorBackendIsTemp(reln->smgr_rlocator) &&
			!umfile_exists(state->filectx, INIT_FORKNUM);
	}
}

void
umclose(SMgrRelation reln, ForkNumber forknum)
{
	UmbraSmgrRelationState *state = reln->smgr_private;

	if (state != NULL && state->filectx != NULL)
	{
		umfile_close(state->filectx, forknum);
		if (forknum == MAIN_FORKNUM &&
			um_uses_three_buckets(reln, forknum))
			umfile_close(state->filectx, UMBRA_METADATA_FORKNUM);
	}
}

void
umdestroy(SMgrRelation reln)
{
	UmbraSmgrRelationState *state = reln->smgr_private;

	if (state != NULL)
	{
		if (state->filectx != NULL)
			umfile_destroy(state->filectx);
		pfree(state);
		reln->smgr_private = NULL;
	}
}

void
umcreate(SMgrRelation reln, ForkNumber forknum, bool isRedo)
{
	UmbraSmgrRelationState *state = reln->smgr_private;

	/* INIT exists only for unlogged relations, which use direct layout. */
	if (forknum == INIT_FORKNUM)
	{
		Assert(state != NULL);
		state->uses_three_buckets = false;
	}
	umfile_create(um_get_filectx(reln), forknum, isRedo);
}

void
uminitnewrelation(SMgrRelation reln, bool needs_wal)
{
	UmbraSmgrRelationState *state = reln->smgr_private;

	Assert(state != NULL);
	state->uses_three_buckets = needs_wal;
}

/*
 * Choose a transition from the slot cached with the shared buffer.  A missing
 * selector page represents slot 0 and is materialized when the shift publishes.
 */
bool
UmChooseSlotShift(SMgrRelation reln, ForkNumber forknum,
				  BlockNumber logical_block, uint8 cached_active_slot,
				  bool selector_page_present,
				  UmbraSlotShift *shift)
{
	UmbraSmgrRelationState *state;

	Assert(shift != NULL);
	MemSet(shift, 0, sizeof(*shift));
	if (reln == NULL || InRecovery ||
		IsBootstrapProcessingMode() || IsInitProcessingMode() ||
		!UmbraActiveSlotIsValid(cached_active_slot) ||
		!um_uses_selector_slots(reln, forknum))
		return false;

	state = reln->smgr_private;
	if (state == NULL || state->filectx == NULL)
		return false;
	if (!selector_page_present && cached_active_slot != 0)
		elog(PANIC, "Umbra buffer has a nonzero slot without a selector");

	shift->reln = reln;
	shift->forknum = forknum;
	shift->logical_block = logical_block;
	shift->source_slot = cached_active_slot;
	shift->target_slot = UmbraNextActiveSlot(cached_active_slot);
	shift->selected = true;
	return true;
}

void
UmPublishSlotShift(UmbraSlotShift *shift, XLogRecPtr lsn)
{
	UmbraSmgrRelationState *state;

	Assert(shift != NULL);
	Assert(shift->selected);
	Assert(shift->reln != NULL);
	Assert(XLogRecPtrIsValid(lsn));
	state = shift->reln->smgr_private;
	Assert(state != NULL && state->filectx != NULL);
	MapPublishSlotShift(state->filectx, shift->reln->smgr_rlocator,
						shift->forknum, shift->logical_block,
						shift->source_slot,
						shift->target_slot, lsn);
	shift->selected = false;
	shift->reln = NULL;
}

bool
UmCheckpointWriteSourceSlot(SMgrRelation reln, ForkNumber forknum,
							BlockNumber logical_block, uint8 source_slot,
							const void *buffer, BlockNumber *physical_block)
{
	const void *buffers[1] = {buffer};

	if (physical_block != NULL)
		*physical_block = InvalidBlockNumber;
	if (reln == NULL || buffer == NULL || physical_block == NULL ||
		!UmbraActiveSlotIsValid(source_slot) ||
		!um_uses_selector_slots(reln, forknum))
		return false;
	if (!UmbraActiveSlotPhysicalBlock(logical_block, source_slot,
									 physical_block))
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("Umbra slot block mapping overflow for relation %u/%u/%u fork %d",
						reln->smgr_rlocator.locator.spcOid,
						reln->smgr_rlocator.locator.dbOid,
						reln->smgr_rlocator.locator.relNumber,
						(int) forknum)));

	umfile_writev(um_get_filectx(reln), forknum, *physical_block,
				  buffers, 1, false);
	return true;
}

bool
UmUsesMappedSlots(SMgrRelation reln, ForkNumber forknum)
{
	return um_uses_selector_slots(reln, forknum);
}

static bool
um_resolve_slot_physical_block(SMgrRelation reln, ForkNumber forknum,
								BlockNumber logical_block, uint8 slot,
								BlockNumber *physical_block)
{
	if (physical_block != NULL)
		*physical_block = InvalidBlockNumber;
	if (reln == NULL || physical_block == NULL ||
		!UmbraActiveSlotIsValid(slot))
		return false;
	if (!UmUsesMappedSlots(reln, forknum))
		return false;
	if (!UmbraActiveSlotPhysicalBlock(logical_block, slot, physical_block))
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("Umbra slot block mapping overflow for relation %u/%u/%u fork %d",
						reln->smgr_rlocator.locator.spcOid,
						reln->smgr_rlocator.locator.dbOid,
						reln->smgr_rlocator.locator.relNumber, (int) forknum)));
	return true;
}

bool
UmWriteSlot(SMgrRelation reln, ForkNumber forknum,
			BlockNumber logical_block, const void *buffer,
			uint8 slot, BlockNumber *physical_block)
{
	const void *buffers[1] = {buffer};

	if (physical_block != NULL)
		*physical_block = InvalidBlockNumber;
	if (buffer == NULL || physical_block == NULL)
		return false;

	/*
	 * This only writes the supplied existing page to its chosen slot.  It does
	 * not extend the relation or alter its selector; callers use a false result
	 * to take the ordinary smgr write path.
	 */
	/* Match smgrwritev_with_targets() interrupt semantics. */
	HOLD_INTERRUPTS();
	if (!um_resolve_slot_physical_block(reln, forknum, logical_block, slot,
										 physical_block))
	{
		RESUME_INTERRUPTS();
		return false;
	}

	umfile_writev(um_get_filectx(reln), forknum, *physical_block,
				  buffers, 1, false);
	RESUME_INTERRUPTS();
	return true;
}

bool
UmRedoSetActiveSlot(SMgrRelation reln, ForkNumber forknum,
					BlockNumber logical_block, uint8 active_slot)
{
	UmbraFileContext *ctx;
	BlockNumber	physical_nblocks;

	if (!InRecovery || reln == NULL || !um_uses_selector_slots(reln, forknum) ||
		!UmbraActiveSlotIsValid(active_slot))
		elog(PANIC, "Umbra redo targets an invalid active-slot mapping");

	ctx = um_get_filectx(reln);
	if (!umfile_exists(ctx, forknum))
		return false;
	physical_nblocks = umfile_nblocks(ctx, forknum);
	if (logical_block >= physical_nblocks / UMBRA_ACTIVE_SLOT_COUNT)
		return false;

	/* The selector is derived metadata, not an authority for source existence. */
	if (!umfile_exists(ctx, UMBRA_METADATA_FORKNUM))
		umfile_create(ctx, UMBRA_METADATA_FORKNUM, true);

	MapRedoSetActiveSlot(ctx, reln->smgr_rlocator, forknum,
						 logical_block, active_slot);
	return true;
}

bool
UmRedoSlotShift(SMgrRelation reln, ForkNumber forknum,
				BlockNumber logical_block, uint8 source_slot,
				uint8 target_slot, XLogRecPtr shift_lsn)
{
	UmbraFileContext *ctx;

	if (!InRecovery || reln == NULL || !um_uses_selector_slots(reln, forknum) ||
		!UmbraActiveSlotIsValid(source_slot) ||
		!UmbraActiveSlotIsValid(target_slot) ||
		target_slot != UmbraNextActiveSlot(source_slot) ||
		!XLogRecPtrIsValid(shift_lsn))
		elog(PANIC, "Umbra slot-shift WAL targets an inactive mapping");
	ctx = um_get_filectx(reln);
	reln->smgr_cached_nblocks[forknum] = InvalidBlockNumber;
	umfile_create(ctx, forknum, true);
	if (!umfile_exists(ctx, UMBRA_METADATA_FORKNUM))
		umfile_create(ctx, UMBRA_METADATA_FORKNUM, true);

	MapRedoSlotShift(ctx, reln->smgr_rlocator, forknum,
					 logical_block, source_slot, target_slot);
	return true;
}

bool
umexists(SMgrRelation reln, ForkNumber forknum)
{
	return umfile_exists(um_get_filectx(reln), forknum);
}

void
umunlink(RelFileLocatorBackend rlocator, ForkNumber forknum, bool isRedo)
{
	if (forknum == MAIN_FORKNUM || forknum == InvalidForkNumber)
	{
		MapInvalidateRelation(rlocator);
		umfile_unlink(rlocator, UMBRA_METADATA_FORKNUM, isRedo);
	}
	umfile_unlink(rlocator, forknum, isRedo);
}

void
umextend(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum,
		 const void *buffer, bool skipFsync, BlockNumber *physical_block)
{
	const void *buffers[1] = {buffer};
	BlockNumber	logical_eof;
	BlockNumber	physical_capacity;
	BlockNumber	physical_target;

	if (physical_block != NULL)
		*physical_block = InvalidBlockNumber;

	if (!um_uses_three_buckets(reln, forknum))
	{
		umfile_extend(um_get_filectx(reln), forknum, blocknum, buffer,
					  skipFsync);
		if (physical_block != NULL)
			*physical_block = blocknum;
		return;
	}

	logical_eof = um_three_bucket_nblocks(reln, forknum);
	if (blocknum < logical_eof)
		ereport(ERROR,
				(errmsg("cannot extend Umbra three-bucket fork below logical EOF")));
	if (blocknum == MaxBlockNumber ||
		!UmbraThreeBucketPhysicalCapacity(blocknum + 1, &physical_capacity))
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("Umbra three-bucket capacity overflow")));
	/* A truncated tail can retain selectors, but no longer has physical slots. */
	um_reset_selector_range(reln, forknum, logical_eof,
						blocknum + 1 - logical_eof, skipFsync);
	um_ensure_three_bucket_capacity(reln, forknum, physical_capacity,
								skipFsync);
	physical_target = um_active_pblk(reln, forknum, blocknum, NULL);
	umfile_writev(um_get_filectx(reln), forknum, physical_target, buffers, 1,
				  skipFsync);
	if (physical_block != NULL)
		*physical_block = physical_target;
	um_ensure_selector_pages(reln, forknum, logical_eof,
						 blocknum + 1 - logical_eof, skipFsync);
}

void
umzeroextend(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum,
			 int nblocks, bool skipFsync, BlockNumber *physical_blocks)
{
	BlockNumber	logical_end;
	BlockNumber	logical_eof;
	BlockNumber	physical_capacity;

	if (physical_blocks != NULL && nblocks > 0)
	{
		for (int i = 0; i < nblocks; i++)
			physical_blocks[i] = InvalidBlockNumber;
	}

	if (!um_uses_three_buckets(reln, forknum))
	{
		umfile_zeroextend(um_get_filectx(reln), forknum, blocknum, nblocks,
						  skipFsync);
		if (physical_blocks != NULL)
		{
			for (int i = 0; i < nblocks; i++)
				physical_blocks[i] = blocknum + i;
		}
		return;
	}
	if (nblocks <= 0)
		return;
	if ((uint64) blocknum + (uint64) nblocks >= (uint64) InvalidBlockNumber)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("Umbra three-bucket logical range overflow")));
	logical_end = blocknum + (BlockNumber) nblocks;
	logical_eof = um_three_bucket_nblocks(reln, forknum);
	if (logical_end > logical_eof)
	{
		if (!UmbraThreeBucketPhysicalCapacity(logical_end, &physical_capacity))
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("Umbra three-bucket capacity overflow")));
		um_reset_selector_range(reln, forknum, logical_eof,
								logical_end - logical_eof, skipFsync);
		um_ensure_three_bucket_capacity(reln, forknum, physical_capacity,
									skipFsync);
		if (physical_blocks != NULL)
		{
			BlockNumber first_new = Max(blocknum, logical_eof);

			for (BlockNumber logical_block = first_new;
				 logical_block < logical_end;
				 logical_block++)
				physical_blocks[logical_block - blocknum] =
					um_active_pblk(reln, forknum, logical_block, NULL);
		}
		um_ensure_selector_pages(reln, forknum, logical_eof,
								logical_end - logical_eof, skipFsync);
	}
}

bool
umprefetch(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum,
		   int nblocks)
{
	if (um_uses_three_buckets(reln, forknum))
		return true;
	return umfile_prefetch(um_get_filectx(reln), forknum, blocknum, nblocks);
}

uint32
ummaxcombine(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum)
{
	if (um_uses_three_buckets(reln, forknum))
		return 1;
	return umfile_maxcombine(um_get_filectx(reln), forknum, blocknum);
}

void
umreadv(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum,
		void **buffers, BlockNumber nblocks)
{
	if (um_uses_three_buckets(reln, forknum))
	{
		for (BlockNumber i = 0; i < nblocks; i++)
		{
			BlockNumber	physical_block =
				um_active_pblk(reln, forknum, blocknum + i, NULL);

			umfile_readv(um_get_filectx(reln), forknum, physical_block,
						 buffers + i, 1);
		}
		return;
	}
	umfile_readv(um_get_filectx(reln), forknum, blocknum, buffers, nblocks);
}

void
umstartreadv(PgAioHandle *ioh, SMgrRelation reln, ForkNumber forknum,
			 BlockNumber blocknum, void **buffers, BlockNumber nblocks)
{
	BlockNumber	physical_block = blocknum;
	uint8		active_slot = UMBRA_ACTIVE_SLOT_INVALID;
	bool		selector_page_present = false;
	PgAioTargetData *target;

	if (um_uses_three_buckets(reln, forknum))
	{
		Assert(nblocks == 1);
		if (um_uses_selector_slots(reln, forknum))
		{
			if (!UmGetActiveSlot(reln, forknum, blocknum, &active_slot,
								&selector_page_present))
				elog(ERROR, "could not resolve Umbra active slot");
			if (!UmbraActiveSlotPhysicalBlock(blocknum, active_slot,
										&physical_block))
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("Umbra three-bucket block mapping overflow for fork %d",
								(int) forknum)));
		}
		else if (!UmbraSlotZeroPhysicalBlock(blocknum, &physical_block))
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("Umbra three-bucket block mapping overflow for fork %d",
							(int) forknum)));
	}
	pgaio_io_set_target_smgr(ioh, reln, forknum, blocknum, nblocks, false);
	target = pgaio_io_get_target_data(ioh);
	target->smgr.physicalBlockNum = physical_block;
	target->smgr.umbraActiveSlot = active_slot;
	target->smgr.umbraSelectorPagePresent = selector_page_present;
	pgaio_io_register_callbacks(ioh, PGAIO_HCB_MD_READV, 0);
	umfile_startreadv(ioh, um_get_filectx(reln), forknum, physical_block, buffers,
					  nblocks);
}

void
umwritev(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum,
		 const void **buffers, BlockNumber nblocks, bool skipFsync,
		 BlockNumber *physical_blocks)
{
	UmbraFileContext *ctx;

	if (!um_uses_three_buckets(reln, forknum))
	{
		umfile_writev(um_get_filectx(reln), forknum, blocknum, buffers, nblocks,
					  skipFsync);
		if (physical_blocks != NULL)
		{
			for (BlockNumber i = 0; i < nblocks; i++)
				physical_blocks[i] = blocknum + i;
		}
		return;
	}
	if (nblocks == 0)
		return;

	ctx = um_get_filectx(reln);
	for (BlockNumber i = 0; i < nblocks; i++)
	{
		BlockNumber	physical_block =
			um_active_pblk(reln, forknum, blocknum + i, NULL);

		umfile_writev(ctx, forknum, physical_block, &buffers[i], 1,
					  skipFsync);
		if (physical_blocks != NULL)
			physical_blocks[i] = physical_block;
	}
}

void
umwriteback(SMgrRelation reln, ForkNumber forknum,
			BlockNumber blocknum, BlockNumber nblocks)
{
	/* Three-bucket logical ranges must be scheduled with captured targets. */
	if (um_uses_three_buckets(reln, forknum))
		return;
	umfile_writeback(um_get_filectx(reln), forknum, blocknum, nblocks);
}

void
umwritebackphysical(SMgrRelation reln, ForkNumber forknum,
					BlockNumber blocknum, BlockNumber nblocks)
{
	umfile_writeback(um_get_filectx(reln), forknum, blocknum, nblocks);
}

BlockNumber
umnblocks(SMgrRelation reln, ForkNumber forknum)
{
	if (um_uses_three_buckets(reln, forknum))
		return um_three_bucket_nblocks(reln, forknum);
	return umfile_nblocks(um_get_filectx(reln), forknum);
}

void
UmResetSelectorTail(SMgrRelation reln, ForkNumber forknum, BlockNumber first)
{
	if (um_uses_selector_slots(reln, forknum))
		MapResetSelectorTail(um_get_filectx(reln), reln->smgr_rlocator,
							 forknum, first);
}

void
umtruncate(SMgrRelation reln, ForkNumber forknum,
		   BlockNumber old_blocks, BlockNumber nblocks)
{
	BlockNumber	old_physical;
	BlockNumber	new_physical;

	if (um_uses_three_buckets(reln, forknum))
	{
		if (!UmbraThreeBucketPhysicalCapacity(old_blocks, &old_physical) ||
			!UmbraThreeBucketPhysicalCapacity(nblocks, &new_physical))
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("Umbra three-bucket truncation overflow")));
		umfile_truncate(um_get_filectx(reln), forknum, old_physical,
						new_physical);
		return;
	}
	umfile_truncate(um_get_filectx(reln), forknum, old_blocks, nblocks);
}

void
umimmedsync(SMgrRelation reln, ForkNumber forknum)
{
	umfile_immedsync(um_get_filectx(reln), forknum);
}

void
umsyncrelationmetadata(SMgrRelation reln)
{
	if (um_uses_three_buckets(reln, MAIN_FORKNUM))
		ummap_sync_relation_metadata(um_get_filectx(reln),
									 reln->smgr_rlocator);
}

void
umcheckpoint(void)
{
	ummap_checkpoint();
}

void
umregistersync(SMgrRelation reln, ForkNumber forknum)
{
	umfile_registersync(um_get_filectx(reln), forknum);
}

void
umflushdatabasetablespacecache(Oid dbid, Oid spcOid)
{
	MapFlushDatabaseTablespace(dbid, spcOid);
}

void
uminvalidatedatabasecache(Oid dbid)
{
	MapInvalidateDatabase(dbid);
}

void
uminvalidatedatabasetablespacecache(Oid dbid, Oid spcOid)
{
	MapInvalidateDatabaseTablespace(dbid, spcOid);
}

int
umfd(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum, uint32 *off)
{
	/* AIO reopen receives the resolved physical block from target data. */
	return umfile_fd(um_get_filectx(reln), forknum, blocknum, off);
}

static bool
um_uses_three_buckets(SMgrRelation reln, ForkNumber forknum)
{
	UmbraSmgrRelationState *state;

	if (reln == NULL || RelFileLocatorBackendIsTemp(reln->smgr_rlocator))
		return false;
	state = reln->smgr_private;
	return state != NULL && state->uses_three_buckets &&
		UmbraForkUsesThreeBuckets(forknum);
}

static bool
um_uses_selector_slots(SMgrRelation reln, ForkNumber forknum)
{
	return um_uses_three_buckets(reln, forknum) &&
		UmbraForkUsesActiveSlots(forknum);
}

static BlockNumber
um_active_pblk(SMgrRelation reln, ForkNumber forknum,
				   BlockNumber logical_block, uint8 *active_slot)
{
	BlockNumber	physical_block;
	uint8		slot = 0;

	if (active_slot != NULL)
		*active_slot = UMBRA_ACTIVE_SLOT_INVALID;
	if (um_uses_selector_slots(reln, forknum))
	{
		if (!UmGetActiveSlot(reln, forknum, logical_block, &slot, NULL))
			elog(ERROR, "could not resolve Umbra active slot");
		if (active_slot != NULL)
			*active_slot = slot;
	}
	if (!UmbraActiveSlotPhysicalBlock(logical_block, slot,
								  &physical_block))
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("Umbra three-bucket block mapping overflow for fork %d",
						(int) forknum)));
	return physical_block;
}

bool
UmGetActiveSlot(SMgrRelation reln, ForkNumber forknum,
				BlockNumber logical_block, uint8 *active_slot,
				bool *selector_page_present)
{
	if (active_slot != NULL)
		*active_slot = UMBRA_ACTIVE_SLOT_INVALID;
	if (selector_page_present != NULL)
		*selector_page_present = false;
	if (reln == NULL || active_slot == NULL ||
		!um_uses_selector_slots(reln, forknum))
		return false;

	*active_slot = MapGetActiveSlotWithPresence(um_get_filectx(reln),
												reln->smgr_rlocator, forknum,
												logical_block,
												selector_page_present);
	return true;
}

static BlockNumber
um_three_bucket_nblocks(SMgrRelation reln, ForkNumber forknum)
{
	BlockNumber	physical_nblocks = umfile_nblocks(um_get_filectx(reln),
													  forknum);

	/*
	 * As with mdnblocks(), a concurrent zero-extend can expose a partial
	 * physical tail.  A logical block is visible only after all three slots
	 * have been created.
	 */
	return physical_nblocks / UMBRA_ACTIVE_SLOT_COUNT;
}

static void
um_ensure_three_bucket_capacity(SMgrRelation reln, ForkNumber forknum,
								BlockNumber physical_capacity, bool skipFsync)
{
	UmbraFileContext *ctx = um_get_filectx(reln);
	BlockNumber	current_physical = umfile_nblocks(ctx, forknum);

	while (current_physical < physical_capacity)
	{
		uint64		remaining = (uint64) physical_capacity - current_physical;
		int			zero_by = (int) Min(remaining, (uint64) INT_MAX);

		umfile_zeroextend(ctx, forknum, current_physical, zero_by, skipFsync);
		current_physical += (BlockNumber) zero_by;
	}
}

static void
um_reset_selector_range(SMgrRelation reln, ForkNumber forknum,
						BlockNumber first_block, BlockNumber nblocks,
						bool skipFsync)
{
	if (nblocks == 0 || !um_uses_selector_slots(reln, forknum))
		return;
	Assert(CritSectionCount == 0);
	MapResetActiveSlots(um_get_filectx(reln), reln->smgr_rlocator, forknum,
					  first_block, nblocks, skipFsync);
}

static void
um_ensure_selector_pages(SMgrRelation reln, ForkNumber forknum,
						 BlockNumber first_block, BlockNumber nblocks,
						 bool skipFsync)
{
	if (nblocks == 0 || !um_uses_selector_slots(reln, forknum) ||
		CritSectionCount != 0)
		return;
	MapEnsureActiveSlotPages(um_get_filectx(reln), reln->smgr_rlocator,
							 forknum, first_block, nblocks, skipFsync);
}

static UmbraFileContext *
um_get_filectx(SMgrRelation reln)
{
	UmbraSmgrRelationState *state = reln->smgr_private;

	if (state == NULL || state->filectx == NULL)
	{
		umopen(reln);
		state = reln->smgr_private;
	}

	return state->filectx;
}
