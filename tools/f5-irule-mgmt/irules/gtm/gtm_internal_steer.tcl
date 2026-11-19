when DNS_REQUEST {
    # Steer RFC1918 clients to the internal pool, everyone else follows the wide IP LB method
    if { [IP::addr [IP::client_addr] equals 10.0.0.0/8] } {
        pool /Common/pool_app_internal
    }
}
