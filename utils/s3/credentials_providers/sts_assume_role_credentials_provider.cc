/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "sts_assume_role_credentials_provider.hh"

#include "utils/UUID.hh"
#include "utils/aws_sigv4.hh"
#include "utils/http.hh"
#include "utils/s3/client.hh"
#include "utils/s3/default_aws_retry_strategy.hh"

#include <rapidxml.h>
#include <seastar/core/coroutine.hh>
#include <seastar/http/client.hh>
#include <seastar/http/request.hh>
#include <seastar/http/url.hh>
#include <seastar/util/short_streams.hh>

namespace aws {

static logging::logger sts_logger("sts");

sts_assume_role_credentials_provider::sts_assume_role_credentials_provider(const std::string& _host, unsigned _port, bool _is_secured,
        aws_credentials_provider_chain source_chain, retry_strategy_factory retry_factory)
    : sts_host(_host), port(_port), is_secured(_is_secured), _source_chain(std::move(source_chain)), _retry_factory(std::move(retry_factory)) {
}

sts_assume_role_credentials_provider::sts_assume_role_credentials_provider(const std::string& _region, const std::string& _role_arn,
        aws_credentials_provider_chain source_chain)
    : sts_host(seastar::format("sts.{}.amazonaws.com", _region)), region(_region), role_arn(_role_arn)
    , _source_chain(std::move(source_chain))
    , _retry_factory([] { return std::make_unique<default_aws_retry_strategy>(); }) {
}

future<> sts_assume_role_credentials_provider::reload() {
    co_await update_credentials();
}

// Signs a request that has no body with SigV4 for the sts service.
static void sign(http::request& req, const s3::aws_credentials& creds, std::string_view region) {
    const auto amz_date = utils::aws::format_time_point(lowres_system_clock::now());
    req._headers["x-amz-date"] = amz_date;
    if (!creds.session_token.empty()) {
        req._headers["x-amz-security-token"] = creds.session_token;
    }
    std::map<std::string_view, std::string_view> signed_headers;
    signed_headers["host"] = req._headers["Host"];
    for (const auto& [name, value] : req._headers) {
        if (name.starts_with("x-amz-")) {
            signed_headers[name] = value;
        }
    }
    sstring signed_headers_list;
    for (const auto& name : signed_headers | std::views::keys) {
        signed_headers_list += seastar::format("{}{}", signed_headers_list.empty() ? "" : ";", name);
    }
    std::map<std::string_view, std::string_view> query_params;
    for (const auto& [name, values] : req.get_query_params()) {
        query_params[name] = values.back();
    }
    sstring query_string;
    for (const auto& [name, value] : query_params) {
        query_string += seastar::format("{}{}={}", query_string.empty() ? "" : "&", http::internal::url_encode(name), http::internal::url_encode(value));
    }
    const utils::chunked_vector<temporary_buffer<char>> no_body;
    const auto sig = utils::aws::get_signature(creds.access_key_id, creds.secret_access_key, req._headers["Host"], req._url, req._method,
            utils::aws::omit_datestamp_expiration_check, signed_headers_list, signed_headers, &no_body, region, "sts", query_string);
    req._headers["Authorization"] = seastar::format("AWS4-HMAC-SHA256 Credential={}/{}/{}/sts/aws4_request,SignedHeaders={},Signature={}",
            creds.access_key_id, std::string_view(amz_date).substr(0, 8), region, signed_headers_list, sig);
}

future<> sts_assume_role_credentials_provider::update_credentials() {
    const auto source_creds = co_await _source_chain.get_aws_credentials();
    if (!source_creds) {
        throw std::runtime_error(seastar::format("No credentials to sign AssumeRole for {} with", role_arn));
    }
    auto req = http::request::make("POST", sts_host, "/");
    // Just set this version
    // https://github.com/aws/aws-sdk-cpp/blob/8d68be52dcad85095753e069a4355e241f1edb1c/generated/src/aws-cpp-sdk-sts/source/model/AssumeRoleRequest.cpp#L143
    req.set_query_param("Version", "2011-06-15");
    req.set_query_param("DurationSeconds", format("{}", session_duration));
    req.set_query_param("Action", "AssumeRole");
    req.set_query_param("RoleSessionName", format("{}", utils::make_random_uuid()));
    req.set_query_param("RoleArn", role_arn);
    sign(req, source_creds, region);
    http::client http_client(
        std::make_unique<utils::http::dns_connection_factory>(sts_host, port, is_secured, sts_logger), 1, 1024, _retry_factory());
    co_await http_client.make_request(
        std::move(req),
        [this](const http::reply&, input_stream<char>&& in) -> future<> {
            auto input = std::move(in);
            auto body = co_await util::read_entire_stream_contiguous(input);
            creds = parse_creds(body);
        },
        http::reply::status_type::ok);
    co_await http_client.close();
}

s3::aws_credentials sts_assume_role_credentials_provider::parse_creds(sstring& body) {
    auto get_node_safe = []<typename T>(const T* node, const std::string_view node_name) {
        auto child = node->first_node(node_name.data());
        if (!child) {
            throw std::runtime_error(seastar::format("'{}' node is missing in AssumeRole response", node_name));
        }
        return child;
    };
    auto doc = std::make_unique<rapidxml::xml_document<>>();
    try {
        doc->parse<0>(body.data());
    } catch (const rapidxml::parse_error& e) {
        throw std::runtime_error("Cannot parse AssumeRole response");
    }

    const auto root = get_node_safe(doc.get(), "AssumeRoleResponse");
    const auto result = get_node_safe(root, "AssumeRoleResult");
    const auto assumed_role_user = get_node_safe(result, "AssumedRoleUser");
    sts_logger.info("Assuming role for ARN: {}, Assumed Role ID: {}",
                    assumed_role_user->first_node("Arn")->value(),
                    assumed_role_user->first_node("AssumedRoleId")->value());

    // Access the Credentials node
    const auto credentials = get_node_safe(result, "Credentials");
    return {.access_key_id = get_node_safe(credentials, "AccessKeyId")->value(),
            .secret_access_key = get_node_safe(credentials, "SecretAccessKey")->value(),
            .session_token = get_node_safe(credentials, "SessionToken")->value(),
            // Set the expiration to one minute earlier to ensure credentials are renewed slightly before they expire
            .expires_at = seastar::lowres_clock::now() + std::chrono::seconds(session_duration - 60)};
}

} // namespace aws
