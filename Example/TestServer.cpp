#include "ServerImpl.hpp"
#include <ASIOServerClient/ThreadPool.hpp>
#include <chrono>
#include <iostream>

void udpOnData(UDPServer& server, const asio::ip::udp::endpoint& remote, const std::vector<std::uint8_t>& data)
{
	std::string s(data.begin(), data.end());
	std::cout << "[UDP] Received data from:" << remote.address().to_string() << ":" << remote.port() << " TID:" << std::this_thread::get_id() << " Size:" << data.size() << "\nMessage: " << s << std::endl;
	std::vector<std::uint8_t> resend(s.begin(), s.end());
	server.send(remote, resend);
}
int main()
{
	// One ThreadPool (io_context + work guard + run-loop threads) shared by
	// the TCP and the UDP server.
	ThreadPool pool(8);

	Server server(pool.getIoContext(), asio::ip::make_address("0.0.0.0"), 7777, false);
	bool running = true;
	std::cout << "[TCP] Running on " << server.ip << ":" << server.port << std::endl;

	UDPServer server2(pool.getIoContext(), asio::ip::make_address("0.0.0.0"), 7777);
	server2.addDataHandler(udpOnData);
	std::cout << "[UDP] Running on " << server2.ip << ":" << server2.port << std::endl;

	while (running == true)
	{
		std::string input;
		std::cin >> input;
		if (input == "stop" || input == "s")
		{
			running = false;
		}
	}

	// Graceful shutdown: stop the servers first (their pending handlers may
	// still reference them), then stop the pool (releases the work guard,
	// stops the context, joins the threads).
	server.stop();
	server2.stop();
	pool.stop();
}