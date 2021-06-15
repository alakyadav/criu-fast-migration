#ifndef __CR_MEM_H__
#define __CR_MEM_H__

#include <stdbool.h>
#include "int.h"
#include "vma.pb-c.h"
#include "pid.h"
#include "proc_parse.h"
#include "inventory.pb-c.h"

#include <pthread.h>
#include <semaphore.h>

struct parasite_ctl;
struct vm_area_list;
struct page_pipe;
struct pstree_item;
struct vma_area;

struct mem_dump_ctl {
	bool			pre_dump;
	bool			lazy;
	struct proc_pid_stat	*stat;
	InventoryEntry		*parent_ie;
};


extern bool vma_has_guard_gap_hidden(struct vma_area *vma);
extern bool page_is_zero(u64 pme);
extern bool page_in_parent(bool dirty);
extern int prepare_mm_pid(struct pstree_item *i);
extern void prepare_cow_vmas(void);
extern int do_task_reset_dirty_track(int pid);
extern unsigned long dump_pages_args_size(struct vm_area_list *vmas);
extern int parasite_dump_pages_seized(struct pstree_item *item,
				      struct vm_area_list *vma_area_list,
				      struct mem_dump_ctl *mdc,
				      struct parasite_ctl *ctl);

#define PME_PRESENT		(1ULL << 63)
#define PME_SWAP		(1ULL << 62)
#define PME_FILE		(1ULL << 61)
#define PME_SOFT_DIRTY		(1ULL << 55)
#define PME_PSHIFT_BITS		(6)
#define PME_STATUS_BITS		(3)
#define PME_STATUS_OFFSET	(64 - PME_STATUS_BITS)
#define PME_PSHIFT_OFFSET	(PME_STATUS_OFFSET - PME_PSHIFT_BITS)
#define PME_PFRAME_MASK		((1ULL << PME_PSHIFT_OFFSET) - 1)
#define PME_PFRAME(x)		((x) & PME_PFRAME_MASK)

struct task_restore_args;
int open_vmas(struct pstree_item *t);
int prepare_vmas(struct pstree_item *t, struct task_restore_args *ta);
int unmap_guard_pages(struct pstree_item *t);
int prepare_mappings(struct pstree_item *t);
bool should_dump_page(VmaEntry *vmae, u64 pme);

extern unsigned long long uncomp_bytes;
extern unsigned long long comp_bytes;

extern u32 idx_len;
extern int64_t bound;
extern u32 page_len;

extern u8 n_threads;
extern char **del_caches;
extern char *input_bufs;
extern u32 cons_count;
extern u32 prod_count;
extern u64 num_lines;
extern u64 line_len;
extern int *threads_sockets;

extern pthread_mutex_t lock_ready, lock_done;
extern sem_t s_prod, s_cons;
extern int head_ready, head_done;
extern int *stack_ready, *stack_done;

int *ask_data;

extern u32 min_seq;
extern u32 max_seq;

extern int min_idx;
extern int max_idx;

extern int n_oblocks;

extern char *output_bufs;
extern int comp_end;
extern int del_flags;

int is_full(int ready);
int is_empty(int ready);
int insert(int x, int ready);
int pop(int ready);
void *delta_thread(void *id);

char *get_line(u64 n, int tid);
int64_t *get_count(char *line);
u64 get_key_buf(char *buf);

void clear_cache_count(char **dedup_cache);
void clear_cache_dirty(char *input_bufs);

#endif /* __CR_MEM_H__ */
