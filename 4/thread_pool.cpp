#include "thread_pool.h"

#include <pthread.h>
#include <time.h>
#include <errno.h>

#include <cmath>
#include <deque>
#include <vector>

struct thread_task {
	thread_task_f function;
	mutable pthread_mutex_t mutex;
	pthread_cond_t cond;
	struct thread_pool *pool;
	bool is_pushed;
	bool is_running;
	bool is_finished;
	bool is_detached;
};

struct thread_pool {
	std::vector<pthread_t> threads;
	std::deque<thread_task *> queue;
	pthread_mutex_t mutex;
	pthread_cond_t cond;
	int max_threads;
	int busy_threads;
	int task_count;
	bool is_stopping;
};

static void
thread_pool_dec_task_count(struct thread_pool *pool)
{
	pthread_mutex_lock(&pool->mutex);
	--pool->task_count;
	pthread_mutex_unlock(&pool->mutex);
}

static void
thread_task_destroy(struct thread_task *task)
{
	pthread_cond_destroy(&task->cond);
	pthread_mutex_destroy(&task->mutex);
	delete task;
}

static void *
thread_pool_worker_main(void *arg)
{
	struct thread_pool *pool = (struct thread_pool *)arg;
	while (true) {
		pthread_mutex_lock(&pool->mutex);
		while (pool->queue.empty() && !pool->is_stopping)
			pthread_cond_wait(&pool->cond, &pool->mutex);
		if (pool->queue.empty() && pool->is_stopping) {
			pthread_mutex_unlock(&pool->mutex);
			break;
		}

		struct thread_task *task = pool->queue.front();
		pool->queue.pop_front();
		++pool->busy_threads;
		pthread_mutex_unlock(&pool->mutex);

		pthread_mutex_lock(&task->mutex);
		task->is_running = true;
		pthread_mutex_unlock(&task->mutex);

		task->function();

		bool need_destroy = false;
		pthread_mutex_lock(&task->mutex);
		task->is_running = false;
		task->is_finished = true;
		need_destroy = task->is_detached;
		pthread_cond_broadcast(&task->cond);
		pthread_mutex_unlock(&task->mutex);

		if (need_destroy) {
			thread_pool_dec_task_count(pool);
			thread_task_destroy(task);
		}

		pthread_mutex_lock(&pool->mutex);
		--pool->busy_threads;
		pthread_mutex_unlock(&pool->mutex);
	}
	return nullptr;
}

static void
thread_pool_maybe_start_worker(struct thread_pool *pool)
{
	if ((int)pool->threads.size() >= pool->max_threads)
		return;
	if ((int)pool->threads.size() > pool->busy_threads)
		return;

	pthread_t thread;
	if (pthread_create(&thread, nullptr, thread_pool_worker_main, pool) == 0)
		pool->threads.push_back(thread);
}

int
thread_pool_new(int thread_count, struct thread_pool **pool)
{
	if (thread_count <= 0 || thread_count > TPOOL_MAX_THREADS)
		return TPOOL_ERR_INVALID_ARGUMENT;

	struct thread_pool *p = new thread_pool();
	pthread_mutex_init(&p->mutex, nullptr);
	pthread_cond_init(&p->cond, nullptr);
	p->max_threads = thread_count;
	p->busy_threads = 0;
	p->task_count = 0;
	p->is_stopping = false;
	p->threads.reserve(thread_count);
	*pool = p;
	return 0;
}

int
thread_pool_delete(struct thread_pool *pool)
{
	pthread_mutex_lock(&pool->mutex);
	if (pool->task_count != 0) {
		pthread_mutex_unlock(&pool->mutex);
		return TPOOL_ERR_HAS_TASKS;
	}
	pool->is_stopping = true;
	pthread_cond_broadcast(&pool->cond);
	pthread_mutex_unlock(&pool->mutex);

	for (pthread_t thread : pool->threads)
		pthread_join(thread, nullptr);

	pthread_cond_destroy(&pool->cond);
	pthread_mutex_destroy(&pool->mutex);
	delete pool;
	return 0;
}

int
thread_pool_push_task(struct thread_pool *pool, struct thread_task *task)
{
	pthread_mutex_lock(&pool->mutex);
	if (pool->task_count >= TPOOL_MAX_TASKS) {
		pthread_mutex_unlock(&pool->mutex);
		return TPOOL_ERR_TOO_MANY_TASKS;
	}

	pthread_mutex_lock(&task->mutex);
	task->pool = pool;
	task->is_pushed = true;
	task->is_running = false;
	task->is_finished = false;
	task->is_detached = false;
	pthread_mutex_unlock(&task->mutex);

	pool->queue.push_back(task);
	++pool->task_count;
	thread_pool_maybe_start_worker(pool);
	pthread_cond_signal(&pool->cond);
	pthread_mutex_unlock(&pool->mutex);
	return 0;
}

int
thread_task_new(struct thread_task **task, const thread_task_f &function)
{
	struct thread_task *t = new thread_task();
	t->function = function;
	pthread_mutex_init(&t->mutex, nullptr);
	pthread_cond_init(&t->cond, nullptr);
	t->pool = nullptr;
	t->is_pushed = false;
	t->is_running = false;
	t->is_finished = false;
	t->is_detached = false;
	*task = t;
	return 0;
}

bool
thread_task_is_finished(const struct thread_task *task)
{
	pthread_mutex_lock(&task->mutex);
	bool res = task->is_finished;
	pthread_mutex_unlock(&task->mutex);
	return res;
}

bool
thread_task_is_running(const struct thread_task *task)
{
	pthread_mutex_lock(&task->mutex);
	bool res = task->is_running;
	pthread_mutex_unlock(&task->mutex);
	return res;
}

int
thread_task_join(struct thread_task *task)
{
	struct thread_pool *pool = nullptr;

	pthread_mutex_lock(&task->mutex);
	if (!task->is_pushed) {
		pthread_mutex_unlock(&task->mutex);
		return TPOOL_ERR_TASK_NOT_PUSHED;
	}
	while (!task->is_finished)
		pthread_cond_wait(&task->cond, &task->mutex);
	pool = task->pool;
	task->is_pushed = false;
	task->pool = nullptr;
	pthread_mutex_unlock(&task->mutex);

	thread_pool_dec_task_count(pool);
	return 0;
}

#if NEED_TIMED_JOIN

static int
thread_task_make_deadline(double timeout, struct timespec *deadline)
{
	if (!std::isfinite(timeout))
		return -1;
	if (timeout <= 0)
		return 0;

	struct timespec now;
	clock_gettime(CLOCK_REALTIME, &now);

	long long sec_part = (long long)timeout;
	double frac_part = timeout - (double)sec_part;
	long long nsec_part = (long long)(frac_part * 1000000000.0);

	deadline->tv_sec = now.tv_sec + sec_part;
	deadline->tv_nsec = now.tv_nsec + nsec_part;
	if (deadline->tv_nsec >= 1000000000L) {
		deadline->tv_sec += deadline->tv_nsec / 1000000000L;
		deadline->tv_nsec %= 1000000000L;
	}
	return 1;
}

int
thread_task_timed_join(struct thread_task *task, double timeout)
{
	struct thread_pool *pool = nullptr;

	pthread_mutex_lock(&task->mutex);
	if (!task->is_pushed) {
		pthread_mutex_unlock(&task->mutex);
		return TPOOL_ERR_TASK_NOT_PUSHED;
	}

	struct timespec deadline;
	int deadline_mode = thread_task_make_deadline(timeout, &deadline);
	if (deadline_mode == 0 && !task->is_finished) {
		pthread_mutex_unlock(&task->mutex);
		return TPOOL_ERR_TIMEOUT;
	}

	while (!task->is_finished) {
		int rc;
		if (deadline_mode < 0) {
			rc = pthread_cond_wait(&task->cond, &task->mutex);
		} else {
			rc = pthread_cond_timedwait(&task->cond, &task->mutex,
						   &deadline);
			if (rc == ETIMEDOUT && !task->is_finished) {
				pthread_mutex_unlock(&task->mutex);
				return TPOOL_ERR_TIMEOUT;
			}
		}
		(void)rc;
	}

	pool = task->pool;
	task->is_pushed = false;
	task->pool = nullptr;
	pthread_mutex_unlock(&task->mutex);

	thread_pool_dec_task_count(pool);
	return 0;
}

#endif

int
thread_task_delete(struct thread_task *task)
{
	pthread_mutex_lock(&task->mutex);
	if (task->is_pushed) {
		pthread_mutex_unlock(&task->mutex);
		return TPOOL_ERR_TASK_IN_POOL;
	}
	pthread_mutex_unlock(&task->mutex);

	thread_task_destroy(task);
	return 0;
}

#if NEED_DETACH

int
thread_task_detach(struct thread_task *task)
{
	struct thread_pool *pool = nullptr;
	bool need_destroy_now = false;

	pthread_mutex_lock(&task->mutex);
	if (!task->is_pushed) {
		pthread_mutex_unlock(&task->mutex);
		return TPOOL_ERR_TASK_NOT_PUSHED;
	}
	if (task->is_finished) {
		pool = task->pool;
		task->is_pushed = false;
		task->pool = nullptr;
		need_destroy_now = true;
	} else {
		task->is_detached = true;
	}
	pthread_mutex_unlock(&task->mutex);

	if (need_destroy_now) {
		thread_pool_dec_task_count(pool);
		thread_task_destroy(task);
	}
	return 0;
}

#endif