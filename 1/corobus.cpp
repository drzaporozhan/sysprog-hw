#include "corobus.h"

#include "libcoro.h"
#include "rlist.h"

#include <assert.h>
#include <deque>

/**
 * One coroutine waiting to be woken up in a list of other suspended coros.
 */
struct wakeup_entry {
	struct rlist base;
	struct coro *coro;
};

/** A queue of suspended coros waiting to be woken up. */
struct wakeup_queue {
	struct rlist coros;
};

static void
wakeup_queue_create(struct wakeup_queue *queue)
{
	rlist_create(&queue->coros);
}

/** Suspend the current coroutine until it is woken up. */
static void
wakeup_queue_suspend_this(struct wakeup_queue *queue)
{
	struct wakeup_entry entry;
	entry.coro = coro_this();
	rlist_add_tail_entry(&queue->coros, &entry, base);
	coro_suspend();
	/*
	 * The entry lives on the coroutine stack. It is safe to keep it
	 * linked while the coroutine is suspended.
	 */
	rlist_del_entry(&entry, base);
}

/** Wakeup the first coroutine in the queue (FIFO). */
static void
wakeup_queue_wakeup_first(struct wakeup_queue *queue)
{
	if (rlist_empty(&queue->coros))
		return;
	struct wakeup_entry *entry = rlist_first_entry(&queue->coros,
		struct wakeup_entry, base);
	coro_wakeup(entry->coro);
}

/** Wakeup all coroutines in the queue. */
static void
wakeup_queue_wakeup_all(struct wakeup_queue *queue)
{
	struct wakeup_entry *entry;
	rlist_foreach_entry(entry, &queue->coros, base) {
		coro_wakeup(entry->coro);
	}
}

struct coro_bus_channel {
	size_t size_limit;
	bool is_closed;
	struct wakeup_queue send_queue;
	struct wakeup_queue recv_queue;
	std::deque<unsigned> data;
};

struct coro_bus {
	struct coro_bus_channel **channels;
	int channel_count;

	/* Used by broadcast() to sleep until "all channels have space". */
	struct wakeup_queue broadcast_queue;
};

static enum coro_bus_error_code global_error = CORO_BUS_ERR_NONE;

enum coro_bus_error_code
coro_bus_errno(void)
{
	return global_error;
}

void
coro_bus_errno_set(enum coro_bus_error_code err)
{
	global_error = err;
}

static struct coro_bus_channel *
coro_bus_channel_get(struct coro_bus *bus, int channel)
{
	if (bus == NULL || channel < 0 || channel >= bus->channel_count) {
		coro_bus_errno_set(CORO_BUS_ERR_NO_CHANNEL);
		return NULL;
	}
	struct coro_bus_channel *ch = bus->channels[channel];
	if (ch == NULL || ch->is_closed) {
		coro_bus_errno_set(CORO_BUS_ERR_NO_CHANNEL);
		return NULL;
	}
	return ch;
}

static unsigned
coro_bus_open_channel_count(struct coro_bus *bus)
{
	unsigned cnt = 0;
	for (int i = 0; i < bus->channel_count; ++i) {
		struct coro_bus_channel *ch = bus->channels[i];
		if (ch != NULL && !ch->is_closed)
			++cnt;
	}
	return cnt;
}

struct coro_bus *
coro_bus_new(void)
{
	struct coro_bus *bus = new coro_bus();
	bus->channels = NULL;
	bus->channel_count = 0;
	wakeup_queue_create(&bus->broadcast_queue);
	coro_bus_errno_set(CORO_BUS_ERR_NONE);
	return bus;
}

void
coro_bus_delete(struct coro_bus *bus)
{
	if (bus == NULL)
		return;

	/* Defensive: wake broadcast waiters (normally there should be none). */
	wakeup_queue_wakeup_all(&bus->broadcast_queue);
	coro_yield();

	for (int i = 0; i < bus->channel_count; ++i) {
		if (bus->channels[i] != NULL && !bus->channels[i]->is_closed)
			coro_bus_channel_close(bus, i);
	}

	delete[] bus->channels;
	delete bus;
}

int
coro_bus_channel_open(struct coro_bus *bus, size_t size_limit)
{
	assert(bus != NULL);

	struct coro_bus_channel *ch = new coro_bus_channel();
	ch->size_limit = size_limit;
	ch->is_closed = false;
	wakeup_queue_create(&ch->send_queue);
	wakeup_queue_create(&ch->recv_queue);

	/* Reuse a free descriptor if any. */
	for (int i = 0; i < bus->channel_count; ++i) {
		if (bus->channels[i] == NULL) {
			bus->channels[i] = ch;
			coro_bus_errno_set(CORO_BUS_ERR_NONE);
			return i;
		}
	}

	/* Grow the descriptor table. */
	int old_count = bus->channel_count;
	int new_count = (old_count == 0) ? 1 : (old_count * 2);

	struct coro_bus_channel **new_channels =
		new struct coro_bus_channel *[new_count];

	for (int i = 0; i < new_count; ++i)
		new_channels[i] = NULL;
	for (int i = 0; i < old_count; ++i)
		new_channels[i] = bus->channels[i];

	delete[] bus->channels;
	bus->channels = new_channels;
	bus->channel_count = new_count;

	bus->channels[old_count] = ch;
	coro_bus_errno_set(CORO_BUS_ERR_NONE);
	return old_count;
}

void
coro_bus_channel_close(struct coro_bus *bus, int channel)
{
	assert(bus != NULL);
	assert(channel >= 0 && channel < bus->channel_count);
	struct coro_bus_channel *ch = bus->channels[channel];
	assert(ch != NULL);
	assert(!ch->is_closed);

	ch->is_closed = true;

	/* Wake all waiters (senders and receivers). */
	wakeup_queue_wakeup_all(&ch->send_queue);
	wakeup_queue_wakeup_all(&ch->recv_queue);

	/* Broadcast waiters might become unblocked because a channel is gone. */
	wakeup_queue_wakeup_all(&bus->broadcast_queue);

	/*
	 * Give the woken coroutines a chance to run and unlink their
	 * stack-allocated wait entries from the intrusive lists.
	 */
	coro_yield();

	assert(rlist_empty(&ch->send_queue.coros));
	assert(rlist_empty(&ch->recv_queue.coros));

	bus->channels[channel] = NULL;
	delete ch;
}

int
coro_bus_try_send(struct coro_bus *bus, int channel, unsigned data)
{
	struct coro_bus_channel *ch = coro_bus_channel_get(bus, channel);
	if (ch == NULL)
		return -1;

	if (ch->data.size() >= ch->size_limit) {
		coro_bus_errno_set(CORO_BUS_ERR_WOULD_BLOCK);
		return -1;
	}

	ch->data.push_back(data);
	coro_bus_errno_set(CORO_BUS_ERR_NONE);

	/* New data may unblock one receiver. */
	wakeup_queue_wakeup_first(&ch->recv_queue);

	/* If there is still space, help another waiting sender. */
	if (ch->data.size() < ch->size_limit)
		wakeup_queue_wakeup_first(&ch->send_queue);

	return 0;
}

int
coro_bus_send(struct coro_bus *bus, int channel, unsigned data)
{
	while (true) {
		if (coro_bus_try_send(bus, channel, data) == 0)
			return 0;

		enum coro_bus_error_code err = coro_bus_errno();
		if (err != CORO_BUS_ERR_WOULD_BLOCK)
			return -1;

		struct coro_bus_channel *ch = coro_bus_channel_get(bus, channel);
		assert(ch != NULL);
		wakeup_queue_suspend_this(&ch->send_queue);
	}
}

int
coro_bus_try_recv(struct coro_bus *bus, int channel, unsigned *data)
{
	struct coro_bus_channel *ch = coro_bus_channel_get(bus, channel);
	if (ch == NULL)
		return -1;

	if (ch->data.empty()) {
		coro_bus_errno_set(CORO_BUS_ERR_WOULD_BLOCK);
		return -1;
	}

	*data = ch->data.front();
	ch->data.pop_front();
	coro_bus_errno_set(CORO_BUS_ERR_NONE);

	/* Freed space may unblock one sender. */
	wakeup_queue_wakeup_first(&ch->send_queue);

	/* Broadcast waiters care about freed space in ANY channel. */
	wakeup_queue_wakeup_first(&bus->broadcast_queue);

	/* If still have data, help another waiting receiver. */
	if (!ch->data.empty())
		wakeup_queue_wakeup_first(&ch->recv_queue);

	return 0;
}

int
coro_bus_recv(struct coro_bus *bus, int channel, unsigned *data)
{
	while (true) {
		if (coro_bus_try_recv(bus, channel, data) == 0)
			return 0;

		enum coro_bus_error_code err = coro_bus_errno();
		if (err != CORO_BUS_ERR_WOULD_BLOCK)
			return -1;

		struct coro_bus_channel *ch = coro_bus_channel_get(bus, channel);
		assert(ch != NULL);
		wakeup_queue_suspend_this(&ch->recv_queue);
	}
}

#if NEED_BROADCAST /* Bonus 1 */

int
coro_bus_try_broadcast(struct coro_bus *bus, unsigned data)
{
	if (bus == NULL) {
		coro_bus_errno_set(CORO_BUS_ERR_NO_CHANNEL);
		return -1;
	}

	if (coro_bus_open_channel_count(bus) == 0) {
		coro_bus_errno_set(CORO_BUS_ERR_NO_CHANNEL);
		return -1;
	}

	/* Check atomically: if any channel is full -> send nowhere. */
	for (int i = 0; i < bus->channel_count; ++i) {
		struct coro_bus_channel *ch = bus->channels[i];
		if (ch == NULL || ch->is_closed)
			continue;
		if (ch->data.size() >= ch->size_limit) {
			coro_bus_errno_set(CORO_BUS_ERR_WOULD_BLOCK);
			return -1;
		}
	}

	/* All channels have space -> send to all. */
	for (int i = 0; i < bus->channel_count; ++i) {
		struct coro_bus_channel *ch = bus->channels[i];
		if (ch == NULL || ch->is_closed)
			continue;

		ch->data.push_back(data);

		/* Wake one receiver waiting on that channel. */
		wakeup_queue_wakeup_first(&ch->recv_queue);

		/* If still space, one sender may proceed too. */
		if (ch->data.size() < ch->size_limit)
			wakeup_queue_wakeup_first(&ch->send_queue);
	}

	coro_bus_errno_set(CORO_BUS_ERR_NONE);

	/* Allow another broadcast waiter to re-check (helps avoid deadlocks). */
	wakeup_queue_wakeup_first(&bus->broadcast_queue);

	return 0;
}

int
coro_bus_broadcast(struct coro_bus *bus, unsigned data)
{
	while (true) {
		if (coro_bus_try_broadcast(bus, data) == 0)
			return 0;

		enum coro_bus_error_code err = coro_bus_errno();
		if (err == CORO_BUS_ERR_NO_CHANNEL)
			return -1;
		assert(err == CORO_BUS_ERR_WOULD_BLOCK);

		wakeup_queue_suspend_this(&bus->broadcast_queue);
	}
}

#endif /* Bonus 1 */

#if NEED_BATCH /* Bonus 2 */

int
coro_bus_try_send_v(struct coro_bus *bus, int channel,
	const unsigned *data, unsigned count)
{
	struct coro_bus_channel *ch = coro_bus_channel_get(bus, channel);
	if (ch == NULL)
		return -1;

	if (count == 0) {
		coro_bus_errno_set(CORO_BUS_ERR_NONE);
		return 0;
	}

	size_t used = ch->data.size();
	size_t lim = ch->size_limit;
	size_t free = (used >= lim) ? 0 : (lim - used);

	if (free == 0) {
		coro_bus_errno_set(CORO_BUS_ERR_WOULD_BLOCK);
		return -1;
	}

	unsigned send_n = count;
	if ((size_t)send_n > free)
		send_n = (unsigned)free;

	for (unsigned i = 0; i < send_n; ++i)
		ch->data.push_back(data[i]);

	coro_bus_errno_set(CORO_BUS_ERR_NONE);

	/* New data may unblock one receiver. */
	wakeup_queue_wakeup_first(&ch->recv_queue);

	/* If still space, help another waiting sender. */
	if (ch->data.size() < ch->size_limit)
		wakeup_queue_wakeup_first(&ch->send_queue);

	return (int)send_n;
}

int
coro_bus_send_v(struct coro_bus *bus, int channel,
	const unsigned *data, unsigned count)
{
	while (true) {
		struct coro_bus_channel *ch = coro_bus_channel_get(bus, channel);
		if (ch == NULL)
			return -1;

		if (count == 0) {
			coro_bus_errno_set(CORO_BUS_ERR_NONE);
			return 0;
		}

		size_t used = ch->data.size();
		size_t lim = ch->size_limit;
		size_t free = (used >= lim) ? 0 : (lim - used);

		if (free == 0) {
			wakeup_queue_suspend_this(&ch->send_queue);
			continue;
		}

		unsigned send_n = count;
		if ((size_t)send_n > free)
			send_n = (unsigned)free;

		for (unsigned i = 0; i < send_n; ++i)
			ch->data.push_back(data[i]);

		coro_bus_errno_set(CORO_BUS_ERR_NONE);

		wakeup_queue_wakeup_first(&ch->recv_queue);
		if (ch->data.size() < ch->size_limit)
			wakeup_queue_wakeup_first(&ch->send_queue);

		return (int)send_n;
	}
}

int
coro_bus_try_recv_v(struct coro_bus *bus, int channel,
	unsigned *data, unsigned capacity)
{
	struct coro_bus_channel *ch = coro_bus_channel_get(bus, channel);
	if (ch == NULL)
		return -1;

	if (capacity == 0) {
		coro_bus_errno_set(CORO_BUS_ERR_NONE);
		return 0;
	}

	if (ch->data.empty()) {
		coro_bus_errno_set(CORO_BUS_ERR_WOULD_BLOCK);
		return -1;
	}

	unsigned recv_n = capacity;
	if ((size_t)recv_n > ch->data.size())
		recv_n = (unsigned)ch->data.size();

	for (unsigned i = 0; i < recv_n; ++i) {
		data[i] = ch->data.front();
		ch->data.pop_front();
	}

	coro_bus_errno_set(CORO_BUS_ERR_NONE);

	/* Freed space may unblock one sender. */
	wakeup_queue_wakeup_first(&ch->send_queue);

	/* Broadcast waiters care about freed space in ANY channel. */
	wakeup_queue_wakeup_first(&bus->broadcast_queue);

	/* If still have data, help another waiting receiver. */
	if (!ch->data.empty())
		wakeup_queue_wakeup_first(&ch->recv_queue);

	return (int)recv_n;
}

int
coro_bus_recv_v(struct coro_bus *bus, int channel,
	unsigned *data, unsigned capacity)
{
	while (true) {
		struct coro_bus_channel *ch = coro_bus_channel_get(bus, channel);
		if (ch == NULL)
			return -1;

		if (capacity == 0) {
			coro_bus_errno_set(CORO_BUS_ERR_NONE);
			return 0;
		}

		if (ch->data.empty()) {
			wakeup_queue_suspend_this(&ch->recv_queue);
			continue;
		}

		unsigned recv_n = capacity;
		if ((size_t)recv_n > ch->data.size())
			recv_n = (unsigned)ch->data.size();

		for (unsigned i = 0; i < recv_n; ++i) {
			data[i] = ch->data.front();
			ch->data.pop_front();
		}

		coro_bus_errno_set(CORO_BUS_ERR_NONE);

		wakeup_queue_wakeup_first(&ch->send_queue);
		wakeup_queue_wakeup_first(&bus->broadcast_queue);
		if (!ch->data.empty())
			wakeup_queue_wakeup_first(&ch->recv_queue);

		return (int)recv_n;
	}
}

#endif /* Bonus 2 */
