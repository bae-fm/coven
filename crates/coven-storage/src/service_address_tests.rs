use super::*;

fn is_read(text: &str) {
    assert_eq!(ServiceAddress::new(text).unwrap().as_str(), text);
}

coven_foundation::test_cases! {
    test;
    is_read;
    a_host_is_an_address("https://storage.example.com");
    a_host_with_a_port_is_an_address("https://storage.example.com:8443");
    plain_http_to_this_computer_is_an_address("http://127.0.0.1:4000");
}

fn is_refused(text: &str) {
    assert_eq!(ServiceAddress::new(text), Err(InvalidServiceAddress(text.to_owned())));
}

coven_foundation::test_cases! {
    test;
    is_refused;
    a_host_without_a_scheme_is_refused("storage.example.com");
    plain_http_to_another_computer_is_refused("http://storage.example.com");
    a_trailing_slash_is_refused("https://storage.example.com/");
    a_path_is_refused("https://storage.example.com/stores");
    a_query_is_refused("https://storage.example.com?store=1");
    a_user_name_is_refused("https://someone@storage.example.com");
    upper_case_is_refused("https://Storage.example.com");
    the_usual_port_is_refused("https://storage.example.com:443");
}
