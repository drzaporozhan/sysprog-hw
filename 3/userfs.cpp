#include "userfs.h"

#include "rlist.h"

#include <stddef.h>
#include <string>
#include <vector>
#include <string.h>

#if NEED_OPEN_FLAGS
static constexpr int UFS_DEFAULT_OPEN_MODE = UFS_READ_WRITE;
#endif

enum {
	BLOCK_SIZE = 512,
	MAX_FILE_SIZE = 1024 * 1024 * 100,
};

/** Global error code. Set from any function on any error. */
static ufs_error_code ufs_error_code = UFS_ERR_NO_ERR;

struct block {
	/** Block memory. */
	char memory[BLOCK_SIZE];
	/** A link in the block list of the owner-file. */
	rlist in_block_list = RLIST_LINK_INITIALIZER;
};

struct file {
	/**
	 * Doubly-linked intrusive list of file blocks. Intrusiveness of the
	 * list gives you the full control over the lifetime of the items in the
	 * list without having to use double pointers with performance penalty.
	 */
	rlist blocks = RLIST_HEAD_INITIALIZER(blocks);
	/** How many file descriptors are opened on the file. */
	int refs = 0;
	/** File name. */
	std::string name;
	/** A link in the global file list. */
	rlist in_file_list = RLIST_LINK_INITIALIZER;

	size_t size = 0;
	bool is_deleted = false;
};

/**
 * Intrusive list of all files. In this case the intrusiveness of the list also
 * grants the ability to remove items from any position in O(1) complexity
 * without having to know their iterator.
 */
static rlist file_list = RLIST_HEAD_INITIALIZER(file_list);

struct filedesc {
	file *atfile = nullptr;
	size_t pos = 0;
#if NEED_OPEN_FLAGS
	int rights = UFS_DEFAULT_OPEN_MODE;
#endif
};

/**
 * An array of file descriptors. When a file descriptor is
 * created, its pointer drops here. When a file descriptor is
 * closed, its place in this array is set to NULL and can be
 * taken by next ufs_open() call.
 */
static std::vector<filedesc*> file_descriptors;

static file *
find_file(const char *filename)
{
	file *f;
	rlist_foreach_entry(f, &file_list, in_file_list) {
		if (f->name == filename)
			return f;
	}
	return nullptr;
}

static filedesc *
get_filedesc(int fd)
{
	if (fd < 0 || static_cast<size_t>(fd) >= file_descriptors.size())
		return nullptr;
	return file_descriptors[fd];
}

static size_t
block_count(const file *f)
{
	if (f->size == 0)
		return 0;
	return (f->size + BLOCK_SIZE - 1) / BLOCK_SIZE;
}

static size_t
block_count_for_size(size_t size)
{
	if (size == 0)
		return 0;
	return (size + BLOCK_SIZE - 1) / BLOCK_SIZE;
}

static block *
get_block_by_index(file *f, size_t index)
{
	block *b;
	size_t i = 0;
	rlist_foreach_entry(b, &f->blocks, in_block_list) {
		if (i == index)
			return b;
		++i;
	}
	return nullptr;
}

static void
free_all_blocks(file *f)
{
	block *b;
	block *tmp;
	rlist_foreach_entry_safe(b, &f->blocks, in_block_list, tmp) {
		rlist_del_entry(b, in_block_list);
		delete b;
	}
}

static void
free_file(file *f)
{
	free_all_blocks(f);
	delete f;
}

static void
maybe_destroy_file(file *f)
{
	if (f != nullptr && f->refs == 0 && f->is_deleted)
		free_file(f);
}

static int
allocate_fd(filedesc *desc)
{
	for (size_t i = 0; i < file_descriptors.size(); ++i) {
		if (file_descriptors[i] == nullptr) {
			file_descriptors[i] = desc;
			return static_cast<int>(i);
		}
	}
	file_descriptors.push_back(desc);
	return static_cast<int>(file_descriptors.size() - 1);
}

static void
ensure_descriptor_position_valid(filedesc *desc)
{
	if (desc->pos > desc->atfile->size)
		desc->pos = desc->atfile->size;
}

static int
ensure_file_capacity(file *f, size_t new_size)
{
	if (new_size > MAX_FILE_SIZE) {
		ufs_error_code = UFS_ERR_NO_MEM;
		return -1;
	}

	size_t have = block_count(f);
	size_t need = block_count_for_size(new_size);
	while (have < need) {
		block *b = new block();
		memset(b->memory, 0, sizeof(b->memory));
		rlist_add_tail_entry(&f->blocks, b, in_block_list);
		++have;
	}
	return 0;
}

#if NEED_OPEN_FLAGS
static int
normalize_open_rights(int flags)
{
	int rights = flags & UFS_READ_WRITE;
	if (rights == 0)
		return UFS_DEFAULT_OPEN_MODE;
	return rights;
}

static bool
can_read(const filedesc *desc)
{
	return (desc->rights & UFS_READ_ONLY) != 0;
}

static bool
can_write(const filedesc *desc)
{
	return (desc->rights & UFS_WRITE_ONLY) != 0;
}
#endif

enum ufs_error_code
ufs_errno()
{
	return ufs_error_code;
}

int
ufs_open(const char *filename, int flags)
{
	file *f = find_file(filename);
	if (f == nullptr) {
		if ((flags & UFS_CREATE) == 0) {
			ufs_error_code = UFS_ERR_NO_FILE;
			return -1;
		}
		f = new file();
		f->name = filename;
		rlist_add_tail_entry(&file_list, f, in_file_list);
	}

	filedesc *desc = new filedesc();
	desc->atfile = f;
#if NEED_OPEN_FLAGS
	desc->rights = normalize_open_rights(flags);
#endif
	++f->refs;
	ufs_error_code = UFS_ERR_NO_ERR;
	return allocate_fd(desc);
}

ssize_t
ufs_write(int fd, const char *buf, size_t size)
{
	filedesc *desc = get_filedesc(fd);
	if (desc == nullptr) {
		ufs_error_code = UFS_ERR_NO_FILE;
		return -1;
	}
#if NEED_OPEN_FLAGS
	if (!can_write(desc)) {
		ufs_error_code = UFS_ERR_NO_PERMISSION;
		return -1;
	}
#endif
	ensure_descriptor_position_valid(desc);
	file *f = desc->atfile;
	if (size == 0) {
		ufs_error_code = UFS_ERR_NO_ERR;
		return 0;
	}

	size_t end_pos = desc->pos + size;
	if (end_pos < desc->pos || ensure_file_capacity(f, end_pos) != 0)
		return -1;

	block *b = get_block_by_index(f, desc->pos / BLOCK_SIZE);
	size_t block_offset = desc->pos % BLOCK_SIZE;
	if (b == nullptr)
		b = get_block_by_index(f, 0);

	size_t remaining = size;
	const char *src = buf;
	while (remaining > 0) {
		size_t chunk = BLOCK_SIZE - block_offset;
		if (chunk > remaining)
			chunk = remaining;
		memcpy(b->memory + block_offset, src, chunk);
		src += chunk;
		remaining -= chunk;
		block_offset = 0;
		if (remaining > 0) {
			rlist *next = rlist_next(&b->in_block_list);
			b = rlist_entry(next, block, in_block_list);
		}
	}

	desc->pos = end_pos;
	if (f->size < end_pos)
		f->size = end_pos;
	ufs_error_code = UFS_ERR_NO_ERR;
	return static_cast<ssize_t>(size);
}

ssize_t
ufs_read(int fd, char *buf, size_t size)
{
	filedesc *desc = get_filedesc(fd);
	if (desc == nullptr) {
		ufs_error_code = UFS_ERR_NO_FILE;
		return -1;
	}
#if NEED_OPEN_FLAGS
	if (!can_read(desc)) {
		ufs_error_code = UFS_ERR_NO_PERMISSION;
		return -1;
	}
#endif
	ensure_descriptor_position_valid(desc);
	file *f = desc->atfile;
	if (desc->pos >= f->size || size == 0) {
		ufs_error_code = UFS_ERR_NO_ERR;
		return 0;
	}

	size_t can_read_size = f->size - desc->pos;
	if (can_read_size > size)
		can_read_size = size;

	block *b = get_block_by_index(f, desc->pos / BLOCK_SIZE);
	size_t block_offset = desc->pos % BLOCK_SIZE;
	size_t remaining = can_read_size;
	char *dst = buf;
	while (remaining > 0) {
		size_t chunk = BLOCK_SIZE - block_offset;
		if (chunk > remaining)
			chunk = remaining;
		memcpy(dst, b->memory + block_offset, chunk);
		dst += chunk;
		remaining -= chunk;
		block_offset = 0;
		if (remaining > 0) {
			rlist *next = rlist_next(&b->in_block_list);
			b = rlist_entry(next, block, in_block_list);
		}
	}

	desc->pos += can_read_size;
	ufs_error_code = UFS_ERR_NO_ERR;
	return static_cast<ssize_t>(can_read_size);
}

int
ufs_close(int fd)
{
	filedesc *desc = get_filedesc(fd);
	if (desc == nullptr) {
		ufs_error_code = UFS_ERR_NO_FILE;
		return -1;
	}

	file *f = desc->atfile;
	file_descriptors[fd] = nullptr;
	delete desc;
	--f->refs;
	maybe_destroy_file(f);
	ufs_error_code = UFS_ERR_NO_ERR;
	return 0;
}

int
ufs_delete(const char *filename)
{
	file *f = find_file(filename);
	if (f == nullptr) {
		ufs_error_code = UFS_ERR_NO_FILE;
		return -1;
	}

	rlist_del_entry(f, in_file_list);
	f->is_deleted = true;
	maybe_destroy_file(f);
	ufs_error_code = UFS_ERR_NO_ERR;
	return 0;
}

#if NEED_RESIZE

int
ufs_resize(int fd, size_t new_size)
{
	filedesc *desc = get_filedesc(fd);
	if (desc == nullptr) {
		ufs_error_code = UFS_ERR_NO_FILE;
		return -1;
	}
#if NEED_OPEN_FLAGS
	if (!can_write(desc)) {
		ufs_error_code = UFS_ERR_NO_PERMISSION;
		return -1;
	}
#endif
	file *f = desc->atfile;
	if (new_size == f->size) {
		ufs_error_code = UFS_ERR_NO_ERR;
		return 0;
	}
	if (new_size > f->size) {
		size_t old_size = f->size;
		if (ensure_file_capacity(f, new_size) != 0)
			return -1;
		if (new_size > old_size) {
			size_t pos = old_size;
			size_t remain = new_size - old_size;
			block *b = get_block_by_index(f, pos / BLOCK_SIZE);
			size_t block_offset = pos % BLOCK_SIZE;
			if (b == nullptr)
				b = get_block_by_index(f, 0);
			while (remain > 0) {
				size_t chunk = BLOCK_SIZE - block_offset;
				if (chunk > remain)
					chunk = remain;
				memset(b->memory + block_offset, 0, chunk);
				remain -= chunk;
				block_offset = 0;
				if (remain > 0) {
					rlist *next = rlist_next(&b->in_block_list);
					b = rlist_entry(next, block, in_block_list);
				}
			}
		}
		f->size = new_size;
		ufs_error_code = UFS_ERR_NO_ERR;
		return 0;
	}

	size_t need = block_count_for_size(new_size);
	size_t have = block_count(f);
	while (have > need) {
		block *b = rlist_last_entry(&f->blocks, block, in_block_list);
		rlist_del_entry(b, in_block_list);
		delete b;
		--have;
	}
	f->size = new_size;
	for (filedesc *fd_ptr : file_descriptors) {
		if (fd_ptr != nullptr && fd_ptr->atfile == f && fd_ptr->pos > new_size)
			fd_ptr->pos = new_size;
	}
	ufs_error_code = UFS_ERR_NO_ERR;
	return 0;
}

#endif

void
ufs_destroy(void)
{
	for (filedesc *&desc : file_descriptors) {
		if (desc == nullptr)
			continue;
		file *f = desc->atfile;
		delete desc;
		desc = nullptr;
		--f->refs;
		maybe_destroy_file(f);
	}
	std::vector<filedesc*>().swap(file_descriptors);

	file *f;
	file *tmp;
	rlist_foreach_entry_safe(f, &file_list, in_file_list, tmp) {
		rlist_del_entry(f, in_file_list);
		free_file(f);
	}
	ufs_error_code = UFS_ERR_NO_ERR;
}
