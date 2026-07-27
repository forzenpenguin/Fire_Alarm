#include <iostream>
#include <boost/asio.hpp>
#include <memory>
#include <string>
#include <chrono>

using boost::asio::ip::udp;
using boost::asio::steady_timer;

class udp_client {
public:
    udp_client(boost::asio::io_context& io, const std::string& host, unsigned short port,
        const std::string& serial_port_name, const std::string& location)
        : io_(io),
        socket_(io, udp::endpoint(udp::v4(), 0)),
        serial_(io),                     // not opened yet
        serial_port_name_(serial_port_name),
        watchdog_timer_(io),
        reconnect_timer_(io),
        arduino_online_(true),
        location_(location)
    {
        udp::resolver resolver(io);
        endpoint_ = *resolver.resolve(udp::v4(), host, std::to_string(port)).begin();

        // Announce our location to the server right away, before doing anything else.
        send_message("Location: " + location_);

        open_serial();     // initial serial open attempt
        start_watchdog();
    }

private:
    // ---------------- Serial port open / reconnect ----------------
    void open_serial() {
        boost::system::error_code ec;
        serial_.open(serial_port_name_, ec);

        if (!ec) {
            serial_.set_option(boost::asio::serial_port_base::baud_rate(9600), ec);
            if (!ec) {
                std::cout << "Serial port " << serial_port_name_ << " opened." << std::endl;
                start_read();
                return;
            }
        }

        schedule_reconnect();
    }

    void schedule_reconnect() {
        reconnect_timer_.expires_after(std::chrono::seconds(1));
        reconnect_timer_.async_wait([this](const boost::system::error_code& error) {
            if (!error) {
                open_serial();
            }
            });
    }

    // ---------------- Serial reading ----------------
    void start_read() {
        boost::asio::async_read_until(serial_, buffer_, '\n',
            [this](const boost::system::error_code& error, size_t /*bytes_transferred*/) {
                if (!error) {
                    std::istream is(&buffer_);
                    std::string line;
                    std::getline(is, line);

                    watchdog_timer_.expires_after(std::chrono::seconds(5));
                    arduino_online_ = true;

                    process_smoke_value(line);
                    start_read();
                }
                else {
                    std::cerr << "SerialReadError: " << error.message()
                        << " -- closing port, will retry connecting." << std::endl;

                    boost::system::error_code close_ec;
                    serial_.close(close_ec);

                    schedule_reconnect();
                }
            });
    }

    void process_smoke_value(const std::string& line) {
        try {
            int smoke_value = std::stoi(line);
            std::cout << "Smoke value: " << smoke_value << std::endl;

            //if (smoke_value > 100) {
                send_message("Smoke: " + std::to_string(smoke_value));
            //}
        }
        catch (const std::exception& e) {
            std::cerr << "ParseError: could not parse '" << line << "' (" << e.what() << ")" << std::endl;
        }
    }

    // ---------------- Watchdog / heartbeat ----------------
    void start_watchdog() {
        watchdog_timer_.expires_after(std::chrono::seconds(5));
        check_watchdog();
    }

    void check_watchdog() {
        watchdog_timer_.async_wait(
            [this](const boost::system::error_code& error) {
                if (error == boost::asio::error::operation_aborted) {
                    check_watchdog();
                    return;
                }

                if (!error) {
                    if (arduino_online_) {
                        arduino_online_ = false;
                        send_message("Arduino offline: no data received in 5 seconds");
                    }
                    watchdog_timer_.expires_after(std::chrono::seconds(5));
                }
                check_watchdog();
            });
    }

    // ---------------- UDP send ----------------
    void send_message(const std::string& text) {
        auto msg = std::make_shared<std::string>(text);
        socket_.async_send_to(
            boost::asio::buffer(*msg), endpoint_,
            [this, msg](const boost::system::error_code& error, size_t bytes_transferred) {
                if (!error) {
                    std::cout << "Sent: " << *msg << " (" << bytes_transferred << " bytes)" << std::endl;
                }
                else {
                    std::cerr << "SendError: " << error.message() << std::endl;
                }
            });
    }

    boost::asio::io_context& io_;
    udp::socket socket_;
    udp::endpoint endpoint_;
    boost::asio::serial_port serial_;
    std::string serial_port_name_;
    boost::asio::streambuf buffer_;
    steady_timer watchdog_timer_;
    steady_timer reconnect_timer_;
    bool arduino_online_;
    std::string location_;
};

int main() {
    const std::string host = "172.16.187.200";
    const unsigned short port = 1234;
    const std::string serial_port_name = "COM4";
    const std::string location = "Gollis University, Idaacada, 26 June, Hargeisa"; // <-- set this to wherever this setup is deployed

    std::cout << "=============================UDP Client===============================" << std::endl;
    try {
        boost::asio::io_context io_context;
        udp_client client(io_context, host, port, serial_port_name, location);
        io_context.run();
    }
    catch (std::exception& e) {
        std::cerr << "Exception: " << e.what() << std::endl;
    }
    return 0;
}
