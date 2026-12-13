//! Check that every Cloud route has a complete, unambiguous response contract.
//!
//! The route macro binds each operation to its request and reply Rust types. This
//! source check validates the route metadata that drives OpenAPI and strict decoding.

use std::collections::BTreeSet;

use lastdb_cloud_api::route::{Body, ResponseBody, ROUTES};

fn main() {
    let mut operations = BTreeSet::new();
    let mut endpoints = BTreeSet::new();
    for route in ROUTES {
        if route.operation_id.is_empty() || !operations.insert(route.operation_id) {
            panic!(
                "empty or duplicate Cloud operation ID: {:?}",
                route.operation_id
            );
        }
        if route.path.is_empty()
            || !endpoints.insert(format!("{}:{}", route.method.as_str(), route.path))
        {
            panic!(
                "empty or duplicate Cloud endpoint: {:?} {:?}",
                route.method, route.path
            );
        }
        if (route.body == Body::Json) != !route.request.is_empty() {
            panic!(
                "request body metadata does not match {}",
                route.operation_id
            );
        }

        let mut statuses = BTreeSet::new();
        let mut successes = 0;
        let mut json_successes = 0;
        for response in route.responses {
            let status = response
                .status
                .parse::<u16>()
                .unwrap_or_else(|_| panic!("invalid status on {}", route.operation_id));
            if !statuses.insert(status) {
                panic!("duplicate status {status} on {}", route.operation_id);
            }
            let success = (200..300).contains(&status);
            if success {
                successes += 1;
            }
            match response.body {
                ResponseBody::Json(schema) => {
                    if !success || schema.is_empty() || schema != route.reply {
                        panic!(
                            "JSON response schema {schema:?} does not match the successful reply of {}",
                            route.operation_id
                        );
                    }
                    json_successes += 1;
                }
                ResponseBody::Error if success => {
                    panic!(
                        "{} declares an error body at success status {status}",
                        route.operation_id
                    );
                }
                ResponseBody::Binary if !success => {
                    panic!(
                        "{} declares binary data at non-success status {status}",
                        route.operation_id
                    );
                }
                ResponseBody::Error | ResponseBody::Binary | ResponseBody::Empty => {}
            }
        }
        if successes != 1 {
            panic!(
                "{} must declare exactly one success status",
                route.operation_id
            );
        }
        if json_successes == 1 && route.reply.is_empty() {
            panic!(
                "{} has a JSON success without a reply type",
                route.operation_id
            );
        }
        if json_successes == 0 && !route.reply.is_empty() {
            panic!(
                "{} has a reply type without a JSON success",
                route.operation_id
            );
        }
    }

    println!("cloud response contracts: {} routes checked", ROUTES.len());
}
