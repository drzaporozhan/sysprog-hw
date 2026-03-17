#include "chat.h"
#include "chat_server.h"

#include <arpa/inet.h>
#include <cerrno>
#include <cctype>
#include <cstdint>
#include <cstring>
#include <deque>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <fcntl.h>
#include <vector>

namespace {

enum chat_packet_type {
	CHAT_PACKET_AUTHOR = 1,
	CHAT_PACKET_MESSAGE = 2,
};

static int
set_nonblocking(int fd)
{
	int flags = fcntl(fd, F_GETFL, 0);
	if (flags < 0)
		return -1;
	if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
		return -1;
	return 0;
}

static int
seconds_to_timeout_ms(double timeout)
{
	if (timeout < 0)
		return -1;
	if (timeout == 0)
		return 0;
	double ms = timeout * 1000.0;
	if (ms > (double)INT32_MAX)
		return INT32_MAX;
	return (int)ms;
}

static void
append_u32(std::string &buf, uint32_t value)
{
	char bytes[4];
	bytes[0] = (char)((value >> 24) & 0xff);
	bytes[1] = (char)((value >> 16) & 0xff);
	bytes[2] = (char)((value >> 8) & 0xff);
	bytes[3] = (char)(value & 0xff);
	buf.append(bytes, sizeof(bytes));
}

static uint32_t
read_u32(const char *data)
{
	return ((uint32_t)(unsigned char)data[0] << 24) |
		((uint32_t)(unsigned char)data[1] << 16) |
		((uint32_t)(unsigned char)data[2] << 8) |
		(uint32_t)(unsigned char)data[3];
}

static std::string
trim_message(std::string_view msg)
{
	size_t begin = 0;
	size_t end = msg.size();
	while (begin < end && std::isspace((unsigned char)msg[begin]) != 0)
		++begin;
	while (end > begin && std::isspace((unsigned char)msg[end - 1]) != 0)
		--end;
	return std::string(msg.substr(begin, end - begin));
}

} // namespace

struct chat_peer {
	/** Client's socket. To read/write messages. */
	int socket = -1;
	/** Output buffer. */
	std::string output_buffer;
	size_t output_offset = 0;
	std::string recv_buffer;
	size_t recv_offset = 0;
	std::string author;
	bool is_dead = false;
};

struct chat_server {
	/** Listening socket. To accept new clients. */
	int socket = -1;
	/** Array of peers. */
	std::vector<chat_peer *> peers;
	std::deque<chat_message *> input_messages;
	int epoll_fd = -1;
	std::string feed_buffer;
};

static void
chat_server_compact_recv_buffer(struct chat_peer *peer)
{
	if (peer->recv_offset == 0)
		return;
	if (peer->recv_offset == peer->recv_buffer.size()) {
		peer->recv_buffer.clear();
		peer->recv_offset = 0;
		return;
	}
	if (peer->recv_offset >= 65536 ||
	    peer->recv_offset * 2 >= peer->recv_buffer.size()) {
		peer->recv_buffer.erase(0, peer->recv_offset);
		peer->recv_offset = 0;
	}
}

static void
chat_server_queue_frame_to_peer(struct chat_peer *peer, uint8_t type,
				const char *payload, uint32_t payload_size)
{
	peer->output_buffer.push_back((char)type);
	append_u32(peer->output_buffer, payload_size);
	if (payload_size != 0)
		peer->output_buffer.append(payload, payload_size);
}

static int
chat_server_flush_peer(struct chat_peer *peer)
{
	while (!peer->is_dead && peer->output_offset < peer->output_buffer.size()) {
		ssize_t rc = send(peer->socket,
			peer->output_buffer.data() + peer->output_offset,
			peer->output_buffer.size() - peer->output_offset, 0);
		if (rc > 0) {
			peer->output_offset += (size_t)rc;
			continue;
		}
		if (rc < 0 && errno == EINTR)
			continue;
		if (rc < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
			break;
		peer->is_dead = true;
		return 0;
	}
	if (peer->output_offset == peer->output_buffer.size()) {
		peer->output_buffer.clear();
		peer->output_offset = 0;
	}
	return 0;
}

static void
chat_server_push_message(struct chat_server *server, const std::string &author,
			 const std::string &data)
{
	chat_message *msg = new chat_message();
#if NEED_AUTHOR
	msg->author = author;
#else
	(void)author;
#endif
	msg->data = data;
	server->input_messages.push_back(msg);
}

static std::string
chat_server_make_broadcast_payload(const std::string &author,
				   const std::string &data)
{
	std::string payload;
#if NEED_AUTHOR
	append_u32(payload, (uint32_t)author.size());
	payload.append(author.data(), author.size());
#else
	append_u32(payload, 0);
#endif
	payload.append(data.data(), data.size());
	return payload;
}

static void
chat_server_broadcast(struct chat_server *server, struct chat_peer *exclude,
		      const std::string &author, const std::string &data)
{
	std::string payload = chat_server_make_broadcast_payload(author, data);
	for (chat_peer *peer : server->peers) {
		if (peer->is_dead || peer == exclude)
			continue;
		chat_server_queue_frame_to_peer(peer, CHAT_PACKET_MESSAGE,
			payload.data(), (uint32_t)payload.size());
		chat_server_flush_peer(peer);
	}
}

static void
chat_server_close_peer(struct chat_server *server, struct chat_peer *peer)
{
	if (peer->is_dead)
		return;
	peer->is_dead = true;
	if (peer->socket >= 0) {
		epoll_ctl(server->epoll_fd, EPOLL_CTL_DEL, peer->socket, NULL);
		close(peer->socket);
		peer->socket = -1;
	}
}

static void
chat_server_cleanup_peers(struct chat_server *server)
{
	size_t write_pos = 0;
	for (size_t i = 0; i < server->peers.size(); ++i) {
		chat_peer *peer = server->peers[i];
		if (peer->is_dead) {
			delete peer;
			continue;
		}
		server->peers[write_pos++] = peer;
	}
	server->peers.resize(write_pos);
}

static int
chat_server_handle_packet(struct chat_server *server, struct chat_peer *peer,
			 uint8_t type, const char *payload, uint32_t payload_size)
{
	if (type == CHAT_PACKET_AUTHOR) {
#if NEED_AUTHOR
		peer->author.assign(payload, payload_size);
#else
		(void)payload;
		(void)payload_size;
#endif
		return 0;
	}
	if (type != CHAT_PACKET_MESSAGE)
		return 0;
	if (payload_size < 4)
		return CHAT_ERR_SYS;
	uint32_t author_size = read_u32(payload);
	if (payload_size < 4u + author_size)
		return CHAT_ERR_SYS;
	std::string data(payload + 4 + author_size, payload_size - 4u - author_size);
	chat_server_push_message(server, peer->author, data);
	chat_server_broadcast(server, peer, peer->author, data);
	return 0;
}

static int
chat_server_parse_peer(struct chat_server *server, struct chat_peer *peer)
{
	while (peer->recv_buffer.size() - peer->recv_offset >= 5) {
		const char *base = peer->recv_buffer.data() + peer->recv_offset;
		uint8_t type = (uint8_t)base[0];
		uint32_t payload_size = read_u32(base + 1);
		size_t frame_size = 5ull + payload_size;
		if (peer->recv_buffer.size() - peer->recv_offset < frame_size)
			break;
		int rc = chat_server_handle_packet(server, peer, type,
			base + 5, payload_size);
		if (rc != 0)
			return rc;
		peer->recv_offset += frame_size;
		chat_server_compact_recv_buffer(peer);
	}
	return 0;
}

static int
chat_server_recv_peer(struct chat_server *server, struct chat_peer *peer)
{
	char buf[65536];
	while (!peer->is_dead) {
		ssize_t rc = recv(peer->socket, buf, sizeof(buf), 0);
		if (rc > 0) {
			peer->recv_buffer.append(buf, (size_t)rc);
			int prc = chat_server_parse_peer(server, peer);
			if (prc != 0)
				return prc;
			continue;
		}
		if (rc == 0) {
			chat_server_close_peer(server, peer);
			break;
		}
		if (errno == EINTR)
			continue;
		if (errno == EAGAIN || errno == EWOULDBLOCK)
			break;
		return CHAT_ERR_SYS;
	}
	return 0;
}

static int
chat_server_accept_new(struct chat_server *server)
{
	while (true) {
		int peer_fd = accept(server->socket, NULL, NULL);
		if (peer_fd >= 0) {
			if (set_nonblocking(peer_fd) != 0) {
				close(peer_fd);
				return CHAT_ERR_SYS;
			}
			chat_peer *peer = new chat_peer();
			peer->socket = peer_fd;
			struct epoll_event ev;
			memset(&ev, 0, sizeof(ev));
			ev.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
			ev.data.ptr = peer;
			if (epoll_ctl(server->epoll_fd, EPOLL_CTL_ADD, peer_fd, &ev) != 0) {
				close(peer_fd);
				delete peer;
				return CHAT_ERR_SYS;
			}
			server->peers.push_back(peer);
			continue;
		}
		if (errno == EINTR)
			continue;
		if (errno == EAGAIN || errno == EWOULDBLOCK)
			break;
		return CHAT_ERR_SYS;
	}
	return 0;
}

static int
chat_server_feed_one(struct chat_server *server, std::string_view msg)
{
	std::string trimmed = trim_message(msg);
	if (trimmed.empty())
		return 0;
	chat_server_push_message(server, "server", trimmed);
	chat_server_broadcast(server, NULL, "server", trimmed);
	return 0;
}

struct chat_server *
chat_server_new(void)
{
	return new chat_server();
}

void
chat_server_delete(struct chat_server *server)
{
	if (server->socket >= 0) {
		if (server->epoll_fd >= 0)
			epoll_ctl(server->epoll_fd, EPOLL_CTL_DEL, server->socket, NULL);
		close(server->socket);
	}
	for (chat_peer *peer : server->peers) {
		if (peer->socket >= 0) {
			if (server->epoll_fd >= 0)
				epoll_ctl(server->epoll_fd, EPOLL_CTL_DEL, peer->socket, NULL);
			close(peer->socket);
		}
		delete peer;
	}
	while (!server->input_messages.empty()) {
		delete server->input_messages.front();
		server->input_messages.pop_front();
	}
	if (server->epoll_fd >= 0)
		close(server->epoll_fd);
	delete server;
}

int
chat_server_listen(struct chat_server *server, uint16_t port)
{
	if (server->socket >= 0)
		return CHAT_ERR_ALREADY_STARTED;
	int sock = socket(AF_INET, SOCK_STREAM, 0);
	if (sock < 0)
		return CHAT_ERR_SYS;
	int one = 1;
	setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
	if (set_nonblocking(sock) != 0) {
		close(sock);
		return CHAT_ERR_SYS;
	}
	struct sockaddr_in addr;
	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_port = htons(port);
	addr.sin_addr.s_addr = htonl(INADDR_ANY);
	if (bind(sock, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
		int err = errno;
		close(sock);
		if (err == EADDRINUSE)
			return CHAT_ERR_PORT_BUSY;
		errno = err;
		return CHAT_ERR_SYS;
	}
	if (listen(sock, SOMAXCONN) != 0) {
		close(sock);
		return CHAT_ERR_SYS;
	}
	int epfd = epoll_create1(0);
	if (epfd < 0) {
		close(sock);
		return CHAT_ERR_SYS;
	}
	struct epoll_event ev;
	memset(&ev, 0, sizeof(ev));
	ev.events = EPOLLIN | EPOLLET;
	ev.data.ptr = server;
	if (epoll_ctl(epfd, EPOLL_CTL_ADD, sock, &ev) != 0) {
		close(epfd);
		close(sock);
		return CHAT_ERR_SYS;
	}
	server->socket = sock;
	server->epoll_fd = epfd;
	return 0;
}

struct chat_message *
chat_server_pop_next(struct chat_server *server)
{
	if (server->input_messages.empty())
		return NULL;
	chat_message *msg = server->input_messages.front();
	server->input_messages.pop_front();
	return msg;
}

int
chat_server_update(struct chat_server *server, double timeout)
{
	if (server->socket < 0 || server->epoll_fd < 0)
		return CHAT_ERR_NOT_STARTED;
	struct epoll_event events[64];
	int rc = epoll_wait(server->epoll_fd, events, 64,
		seconds_to_timeout_ms(timeout));
	if (rc == 0)
		return CHAT_ERR_TIMEOUT;
	if (rc < 0)
		return CHAT_ERR_SYS;
	for (int i = 0; i < rc; ++i) {
		if (events[i].data.ptr == server) {
			int arc = chat_server_accept_new(server);
			if (arc != 0)
				return arc;
			continue;
		}
		chat_peer *peer = (chat_peer *)events[i].data.ptr;
		if (peer->is_dead)
			continue;
		if ((events[i].events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP | EPOLLIN)) != 0) {
			int rrc = chat_server_recv_peer(server, peer);
			if (rrc != 0)
				return rrc;
		}
		if (!peer->is_dead && (events[i].events & EPOLLOUT) != 0)
			chat_server_flush_peer(peer);
	}
	chat_server_cleanup_peers(server);
	return 0;
}

int
chat_server_get_descriptor(const struct chat_server *server)
{
#if NEED_SERVER_FEED
	return server->epoll_fd;
#else
	(void)server;
	return -1;
#endif
}

int
chat_server_get_socket(const struct chat_server *server)
{
	return server->socket;
}

int
chat_server_get_events(const struct chat_server *server)
{
	if (server->socket < 0)
		return 0;
	int res = CHAT_EVENT_INPUT;
	for (chat_peer *peer : server->peers) {
		if (peer->output_offset < peer->output_buffer.size()) {
			res |= CHAT_EVENT_OUTPUT;
			break;
		}
	}
	return res;
}

int
chat_server_feed(struct chat_server *server, const char *msg, uint32_t msg_size)
{
#if NEED_SERVER_FEED
	if (server->socket < 0)
		return CHAT_ERR_NOT_STARTED;
	int arc = chat_server_accept_new(server);
	if (arc != 0)
		return arc;
	server->feed_buffer.append(msg, msg_size);
	size_t begin = 0;
	while (true) {
		size_t pos = server->feed_buffer.find('\n', begin);
		if (pos == std::string::npos)
			break;
		int rc = chat_server_feed_one(server,
			std::string_view(server->feed_buffer).substr(begin, pos - begin));
		if (rc != 0)
			return rc;
		begin = pos + 1;
	}
	if (begin != 0)
		server->feed_buffer.erase(0, begin);
	return 0;
#else
	(void)server;
	(void)msg;
	(void)msg_size;
	return CHAT_ERR_NOT_IMPLEMENTED;
#endif
}
