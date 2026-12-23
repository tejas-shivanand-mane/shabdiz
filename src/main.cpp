#include "client/client.h"
#include "replica/replica.h"

#include <charconv>
#include <csignal>
#include <iostream>

int
main(int argc, char** argv)
{
    std::signal(SIGPIPE, SIG_IGN);
    try
    {
#ifdef ENABLE_CRASH_INJECTION
        bool inject = argc == 7;
        if (inject)
            argc = 4;
#endif
        if (argc < 3 || argc > 4)
            throw std::runtime_error("Usage: bench CONFIG client|load-INDEX|REPLICA_ID [KEYS_ROOT]");
        auto config = Config::load(argv[1]);
        std::string_view role = argv[2];
        unsigned id = 0;
        std::string root = argc == 4 ? argv[3] : "keys";
#ifdef ENABLE_CRASH_INJECTION
        if (inject && (role == "client" || role.starts_with("load-")))
            throw std::runtime_error("Only replicas can be crash targets");
#endif
        if (role.starts_with("load-"))
        {
            auto last = role.data() + role.size();
            auto [end, error] = std::from_chars(role.data() + 5, last, id);
            if (error != std::errc{} || end != last || !id || id >= config.clients())
                throw std::runtime_error("Unconfigured load generator");
            serveLoad(config, id, root + "/" + std::to_string(config.count() + id));
            return 0;
        }
        if (role != "client")
        {
            auto last = role.data() + role.size();
            auto [end, error] = std::from_chars(role.data(), last, id);
            if (error != std::errc{} || end != last || id == 0 || id > config.count())
                throw std::runtime_error("Replica ID must appear in the config");
        }
        auto keyDir = root + "/" + std::to_string(id);
        Network network(config, id, keyDir);
        if (id == 0)
        {
            Client client(config, network, keyDir);
            network.run(client);
        }
        else
        {
            Replica replica(config, id, network, keyDir);
#ifdef ENABLE_CRASH_INJECTION
            if (inject)
                replica.scheduleCrash(argv[4], std::stoul(argv[5]), std::stoul(argv[6]));
#endif
            network.run(replica);
        }
        return 0;
    }
    catch (std::exception const& e)
    {
        std::cerr << (argc > 2 ? argv[2] : "bench") << ": " << e.what() << '\n';
        return 1;
    }
}
