#include <iostream>
#include <boost/asio.hpp>
#include <unordered_map>
#include <memory>
#include <vector>
#include <chrono>
#include <string>

using namespace std;
using boost::asio::ip::udp;

// Holds the persistent info we track for each connected client.
struct client_info {
    int client_id;
    udp::endpoint endpoint;
    string location;
    string status;       // always "FIRE"
    string last_message; // most recent raw message received (smoke value, offline notice, etc.)
    chrono::steady_clock::time_point last_time;

    client_info(int id, const udp::endpoint& ep)
        : client_id(id), endpoint(ep), status("FIRE")
    {
    }
};

class udp_server {
public:
    udp_server(boost::asio::io_context& io, const string& host, unsigned short port)
        : io_context_(io),
        socket_(io, udp::endpoint(boost::asio::ip::make_address(host), port)),
        next_client_id_(1)
    {
        buffer_.resize(1024);
        start_receive();
    }

private:
    void start_receive() {
        socket_.async_receive_from(
            boost::asio::buffer(buffer_), remote_endpoint_,
            [this](const boost::system::error_code& error, size_t bytes_transferred) {
                if (!error) {
                    string msg(buffer_.data(), bytes_transferred);
                    handle_message(msg, remote_endpoint_);
                }
                else {
                    cerr << "ReceiveError: " << error.message() << endl;
                }
                start_receive();
            });
    }

    string key_for(const udp::endpoint& ep) {
        return ep.address().to_string() + ":" + to_string(ep.port());
    }

    void handle_message(const string& msg, const udp::endpoint& sender) {
        string key = key_for(sender);
        auto it = clients_.find(key);

        if (it == clients_.end()) {
            auto client = make_shared<client_info>(next_client_id_++, sender);
            it = clients_.emplace(key, client).first;
            cout << "New client connected: " << key
                << " (Client_ID: " << it->second->client_id << ")" << endl;
        }

        auto& client = it->second;
        client->last_time = chrono::steady_clock::now();

        const string location_prefix = "Location: ";
        if (msg.rfind(location_prefix, 0) == 0) {
            // Message is a location announcement -> store it separately
            client->location = msg.substr(location_prefix.size());
            cout << "Client_ID " << client->client_id << " location set to: "
                << client->location << endl;
        }
        else {
            client->last_message = msg;
            cout << "Received from Client_ID " << client->client_id
                << " (" << key << "): " << msg << endl;
        }
    }

    boost::asio::io_context& io_context_;
    udp::socket socket_;
    udp::endpoint remote_endpoint_;
    vector<char> buffer_;
    unordered_map<string, shared_ptr<client_info>> clients_;
    int next_client_id_;
};

int main() {
    cout << "UDP server" << endl;
    try {
        boost::asio::io_context io_context;
        udp_server server(io_context, "172.16.187.200", 1234);
        io_context.run();
    }
    catch (exception& e) {
        cerr << "Exception: " << e.what() << endl;
    }
    return 0;
}