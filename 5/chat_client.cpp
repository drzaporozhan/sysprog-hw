#include "chat.h"
#include "chat_client.h"

#include <arpa/inet.h>
#include <cerrno>
#include <cctype>
#include <cstdint>
#include <cstring>
#include <deque>
#include <netdb.h>
#include <poll.h>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <fcntl.h>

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

struct chat_client {
	/** Socket connected to the server. */
	int socket = -1;
	/** Array of received messages. */
	std::deque<chat_message *> input_messages;
	/** Output buffer. */
	std::string output_buffer;
	size_t output_offset = 0;
	std::string recv_buffer;
	size_t recv_offset = 0;
	std::string feed_buffer;
	std::string name;
};

static void
chat_client_compact_recv_buffer(struct chat_client *client)
{
	if (client->recv_offset == 0)
		return;
	if (client->recv_offset == client->recv_buffer.size()) {
		client->recv_buffer.clear();
		client->recv_offset = 0;
		return;
	}
	if (client->recv_offset >= 65536 ||
	    client->recv_offset * 2 >= client->recv_buffer.size()) {
		client->recv_buffer.erase(0, client->recv_offset);
		client->recv_offset = 0;
	}
}

static void
chat_client_queue_frame(struct chat_client *client, uint8_t type,
			       const char *payload, uint32_t payload_size)
{
	client->output_buffer.push_back((char)type);
	append_u32(client->output_buffer, payload_size);
	if (payload_size != 0)
		client->output_buffer.append(payload, payload_size);
}

static int
chat_client_flush_output(struct chat_client *client)
{
	while (client->output_offset < client->output_buffer.size()) {
		ssize_t rc = send(client->socket,
			client->output_buffer.data() + client->output_offset,
			client->output_buffer.size() - client->output_offset, 0);
		if (rc > 0) {
			client->output_offset += (size_t)rc;
			continue;
		}
		if (rc < 0 && errno == EINTR)
			continue;
		if (rc < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
			break;
		return CHAT_ERR_SYS;
	}
	if (client->output_offset == client->output_buffer.size()) {
		client->output_buffer.clear();
		client->output_offset = 0;
	}
	return 0;
}

static int
chat_client_parse_frames(struct chat_client *client)
{
	while (client->recv_buffer.size() - client->recv_offset >= 5) {
		const char *base = client->recv_buffer.data() + client->recv_offset;
		uint8_t type = (uint8_t)base[0];
		uint32_t payload_size = read_u32(base + 1);
		size_t frame_size = 5ull + payload_size;
		if (client->recv_buffer.size() - client->recv_offset < frame_size)
			break;
		const char *payload = base + 5;
		if (type == CHAT_PACKET_MESSAGE) {
			if (payload_size < 4)
				return CHAT_ERR_SYS;
			uint32_t author_size = read_u32(payload);
			if (payload_size < 4u + author_size)
				return CHAT_ERR_SYS;
			chat_message *msg = new chat_message();
#if NEED_AUTHOR
			msg->author.assign(payload + 4, author_size);
#endif
			msg->data.assign(payload + 4 + author_size,
				payload_size - 4u - author_size);
			client->input_messages.push_back(msg);
		}
		client->recv_offset += frame_size;
		chat_client_compact_recv_buffer(client);
	}
	return 0;
}

static int
chat_client_recv_input(struct chat_client *client)
{
	char buf[65536];
	while (true) {
		ssize_t rc = recv(client->socket, buf, sizeof(buf), 0);
		if (rc > 0) {
			client->recv_buffer.append(buf, (size_t)rc);
			int prc = chat_client_parse_frames(client);
			if (prc != 0)
				return prc;
			continue;
		}
		if (rc == 0) {
			close(client->socket);
			client->socket = -1;
			return 0;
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
chat_client_feed_message(struct chat_client *client, std::string_view msg)
{
	std::string trimmed = trim_message(msg);
	if (trimmed.empty())
		return 0;
	std::string payload;
	append_u32(payload, 0);
	payload.append(trimmed.data(), trimmed.size());
	chat_client_queue_frame(client, CHAT_PACKET_MESSAGE,
		payload.data(), (uint32_t)payload.size());
	return chat_client_flush_output(client);
}

struct chat_client *
chat_client_new(std::string_view name)
{
	chat_client *client = new chat_client();
	client->name.assign(name.data(), name.size());
	return client;
}

void
chat_client_delete(struct chat_client *client)
{
	if (client->socket >= 0)
		close(client->socket);
	while (!client->input_messages.empty()) {
		delete client->input_messages.front();
		client->input_messages.pop_front();
	}
	delete client;
}

int
chat_client_connect(struct chat_client *client, std::string_view addr)
{
	if (client->socket >= 0)
		return CHAT_ERR_ALREADY_STARTED;
	size_t pos = addr.rfind(':');
	if (pos == std::string_view::npos || pos == 0 || pos + 1 >= addr.size())
		return CHAT_ERR_NO_ADDR;
	std::string host(addr.substr(0, pos));
	std::string port(addr.substr(pos + 1));
	struct addrinfo hints;
	memset(&hints, 0, sizeof(hints));
	hints.ai_family = AF_INET;
	hints.ai_socktype = SOCK_STREAM;
	struct addrinfo *result = nullptr;
	int rc = getaddrinfo(host.c_str(), port.c_str(), &hints, &result);
	if (rc != 0)
		return CHAT_ERR_NO_ADDR;
	int sock = -1;
	for (struct addrinfo *it = result; it != nullptr; it = it->ai_next) {
		sock = socket(it->ai_family, it->ai_socktype, it->ai_protocol);
		if (sock < 0)
			continue;
		if (connect(sock, it->ai_addr, it->ai_addrlen) == 0)
			break;
		close(sock);
		sock = -1;
	}
	freeaddrinfo(result);
	if (sock < 0)
		return CHAT_ERR_SYS;
	if (set_nonblocking(sock) != 0) {
		close(sock);
		return CHAT_ERR_SYS;
	}
	client->socket = sock;
#if NEED_AUTHOR
	chat_client_queue_frame(client, CHAT_PACKET_AUTHOR,
		client->name.data(), (uint32_t)client->name.size());
	int frc = chat_client_flush_output(client);
	if (frc != 0)
		return frc;
#endif
	return 0;
}

struct chat_message *
chat_client_pop_next(struct chat_client *client)
{
	if (client->input_messages.empty())
		return NULL;
	chat_message *msg = client->input_messages.front();
	client->input_messages.pop_front();
	return msg;
}

int
chat_client_update(struct chat_client *client, double timeout)
{
	if (client->socket < 0)
		return CHAT_ERR_NOT_STARTED;
	struct pollfd pfd;
	memset(&pfd, 0, sizeof(pfd));
	pfd.fd = client->socket;
	pfd.events = (short)chat_events_to_poll_events(
		chat_client_get_events(client));
	int rc = poll(&pfd, 1, seconds_to_timeout_ms(timeout));
	if (rc == 0)
		return CHAT_ERR_TIMEOUT;
	if (rc < 0)
		return CHAT_ERR_SYS;
	if ((pfd.revents & (POLLERR | POLLHUP | POLLNVAL | POLLIN)) != 0) {
		rc = chat_client_recv_input(client);
		if (rc != 0)
			return rc;
	}
	if (client->socket >= 0 && (pfd.revents & POLLOUT) != 0) {
		rc = chat_client_flush_output(client);
		if (rc != 0)
			return rc;
	}
	return 0;
}

int
chat_client_get_descriptor(const struct chat_client *client)
{
	return client->socket;
}

int
chat_client_get_events(const struct chat_client *client)
{
	if (client->socket < 0)
		return 0;
	int res = CHAT_EVENT_INPUT;
	if (client->output_offset < client->output_buffer.size())
		res |= CHAT_EVENT_OUTPUT;
	return res;
}

int
chat_client_feed(struct chat_client *client, const char *msg, uint32_t msg_size)
{
	if (client->socket < 0)
		return CHAT_ERR_NOT_STARTED;
	client->feed_buffer.append(msg, msg_size);
	size_t begin = 0;
	while (true) {
		size_t pos = client->feed_buffer.find('\n', begin);
		if (pos == std::string::npos)
			break;
		int rc = chat_client_feed_message(client,
			std::string_view(client->feed_buffer).substr(begin, pos - begin));
		if (rc != 0)
			return rc;
		begin = pos + 1;
	}
	if (begin != 0)
		client->feed_buffer.erase(0, begin);
	return 0;
}
