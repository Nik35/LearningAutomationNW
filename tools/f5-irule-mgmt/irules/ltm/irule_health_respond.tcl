when HTTP_REQUEST priority 100 {
    if { [HTTP::path] equals "/f5-health" } {
        HTTP::respond 200 content "OK" "Content-Type" "text/plain" "Connection" "close"
    }
}
