//! Descriptor resolution against an in-process reflection server.

use super::GrpcReflectionClient;
use anyhow::Result;
use prost_reflect::prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    MethodDescriptorProto, ServiceDescriptorProto,
    field_descriptor_proto::{Label, Type},
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;

const SERVICE: &str = "many.ManyService";

fn message_field(name: &str, number: i32, type_name: &str) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.to_string()),
        number: Some(number),
        label: Some(Label::Optional as i32),
        r#type: Some(Type::Message as i32),
        type_name: Some(type_name.to_string()),
        ..Default::default()
    }
}

fn message(name: &str, fields: Vec<FieldDescriptorProto>) -> DescriptorProto {
    DescriptorProto {
        name: Some(name.to_string()),
        field: fields,
        ..Default::default()
    }
}

fn file(
    name: &str,
    package: &str,
    dependencies: &[&str],
    messages: Vec<DescriptorProto>,
    services: Vec<ServiceDescriptorProto>,
) -> FileDescriptorProto {
    FileDescriptorProto {
        name: Some(name.to_string()),
        package: Some(package.to_string()),
        dependency: dependencies.iter().map(|d| d.to_string()).collect(),
        message_type: messages,
        service: services,
        syntax: Some("proto3".to_string()),
        ..Default::default()
    }
}

/// `many/service.proto` holds `message_count` chained messages, a nested
/// message and `ManyService`, and imports `dep/mid.proto`, which imports
/// `dep/leaf.proto`.
fn fixture(message_count: usize) -> FileDescriptorSet {
    assert!(message_count >= 2, "ManyService.Call needs M0 and M1");
    let leaf = file(
        "dep/leaf.proto",
        "dep",
        &[],
        vec![message("Leaf", vec![])],
        vec![],
    );
    let mid = file(
        "dep/mid.proto",
        "dep",
        &["dep/leaf.proto"],
        vec![message("Mid", vec![message_field("leaf", 1, ".dep.Leaf")])],
        vec![],
    );
    let mut messages: Vec<DescriptorProto> = (0..message_count)
        .map(|i| {
            let mut fields = Vec::new();
            if i + 1 < message_count {
                fields.push(message_field("next", 1, &format!(".many.M{}", i + 1)));
            }
            if i == 0 {
                fields.push(message_field("mid", 2, ".dep.Mid"));
            }
            message(&format!("M{i}"), fields)
        })
        .collect();
    let mut outer = message(
        "Outer",
        vec![message_field("inner", 1, ".many.Outer.Inner")],
    );
    outer.nested_type.push(message("Inner", vec![]));
    messages.push(outer);
    let service = ServiceDescriptorProto {
        name: Some("ManyService".to_string()),
        method: vec![MethodDescriptorProto {
            name: Some("Call".to_string()),
            input_type: Some(".many.M0".to_string()),
            output_type: Some(".many.M1".to_string()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let service_file = file(
        "many/service.proto",
        "many",
        &["dep/mid.proto"],
        messages,
        vec![service],
    );
    FileDescriptorSet {
        file: vec![leaf, mid, service_file],
    }
}

/// A reflection server on an ephemeral port that counts the reflection calls
/// it receives. It stops when dropped.
struct TestServer {
    uri: String,
    requests: Arc<AtomicUsize>,
    _shutdown: oneshot::Sender<()>,
}

impl TestServer {
    async fn start(descriptors: FileDescriptorSet) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let reflection = tonic_reflection::server::Builder::configure()
            .register_file_descriptor_set(descriptors)
            .include_reflection_service(false)
            .build_v1()?;
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = requests.clone();
        let reflection = tonic::service::interceptor::InterceptedService::new(
            reflection,
            move |request: tonic::Request<()>| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(request)
            },
        );
        let (shutdown, stopped) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(reflection)
                .serve_with_incoming_shutdown(TcpIncoming::from(listener), async {
                    let _ = stopped.await;
                })
                .await;
        });
        Ok(Self {
            uri: format!("http://{address}"),
            requests,
            _shutdown: shutdown,
        })
    }

    async fn client(&self) -> Result<GrpcReflectionClient> {
        GrpcReflectionClient::new(self.uri.clone(), Some(Duration::from_secs(5))).await
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

fn assert_has_messages(
    pool: &prost_reflect::DescriptorPool,
    names: impl IntoIterator<Item = impl AsRef<str>>,
) {
    for name in names {
        let name = name.as_ref();
        assert!(
            pool.get_message_by_name(name).is_some(),
            "{name} is missing from the pool"
        );
    }
}

#[tokio::test]
async fn a_service_is_resolved_with_one_request_per_file() -> Result<()> {
    let server = TestServer::start(fixture(10)).await?;
    let client = server.client().await?;

    let pool = client.get_service_with_dependencies(SERVICE).await?;

    // FileContainingSymbol for the service file, then FileByFilename for each import.
    assert_eq!(3, server.requests());
    assert!(pool.get_service_by_name(SERVICE).is_some());
    assert_has_messages(&pool, (0..10).map(|i| format!("many.M{i}")));
    assert_has_messages(&pool, ["many.Outer.Inner", "dep.Mid", "dep.Leaf"]);
    Ok(())
}

#[tokio::test]
async fn a_resolved_service_serves_its_messages_from_the_cache() -> Result<()> {
    let server = TestServer::start(fixture(10)).await?;
    let client = server.client().await?;
    client.get_service_with_dependencies(SERVICE).await?;
    let after_first = server.requests();

    client.get_service_with_dependencies(SERVICE).await?;
    let chained = client.get_message_descriptor("many.M5").await?;
    let nested = client.get_message_descriptor("many.Outer.Inner").await?;

    assert_eq!(after_first, server.requests());
    assert_eq!("many.M5", chained.full_name());
    assert_eq!("many.Outer.Inner", nested.full_name());
    Ok(())
}

#[tokio::test]
async fn a_message_is_resolved_with_its_imports() -> Result<()> {
    let server = TestServer::start(fixture(10)).await?;
    let client = server.client().await?;

    let descriptor = client.get_message_descriptor("dep.Mid").await?;

    let leaf = descriptor
        .get_field_by_name("leaf")
        .expect("Mid has a leaf field");
    assert_eq!(
        Some("dep.Leaf"),
        leaf.kind().as_message().map(|m| m.full_name())
    );
    Ok(())
}

#[tokio::test]
async fn a_message_without_imports_needs_one_request() -> Result<()> {
    let server = TestServer::start(fixture(10)).await?;
    let client = server.client().await?;

    let descriptor = client.get_message_descriptor("dep.Leaf").await?;

    assert_eq!("dep.Leaf", descriptor.full_name());
    assert_eq!(1, server.requests());
    Ok(())
}

#[tokio::test]
async fn an_unknown_symbol_is_an_error_and_is_not_cached() -> Result<()> {
    let server = TestServer::start(fixture(10)).await?;
    let client = server.client().await?;

    let result = client.get_service_with_dependencies("many.Missing").await;

    let error = result.expect_err("an unknown symbol must not resolve");
    assert!(
        format!("{error:#}").contains("many.Missing"),
        "the error should name the symbol: {error:#}"
    );
    // A cached failure would answer the second lookup without asking the server.
    let after_first = server.requests();
    assert!(
        client
            .get_service_with_dependencies("many.Missing")
            .await
            .is_err()
    );
    assert_eq!(after_first + 1, server.requests());
    Ok(())
}

/// Resolution used to recurse once per message type, overflowing the 2 MiB
/// tokio worker stack of debug builds for services with ~120 message types.
#[test]
fn the_stack_use_does_not_grow_with_the_message_count() -> Result<()> {
    const MESSAGE_COUNT: usize = 400;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_stack_size(1 << 20)
        .enable_all()
        .build()?;
    let resolution = runtime.spawn(async {
        let server = TestServer::start(fixture(MESSAGE_COUNT)).await?;
        let client = server.client().await?;
        let pool = client.get_service_with_dependencies(SERVICE).await?;
        anyhow::Ok(pool.all_messages().count())
    });

    let message_count = runtime.block_on(resolution)??;

    // The chained messages plus Outer, Outer.Inner, dep.Mid and dep.Leaf.
    assert_eq!(MESSAGE_COUNT + 4, message_count);
    Ok(())
}

/// Servers such as grpc-go answer with a file together with its imports.
#[test]
fn a_file_returned_with_its_imports_is_neither_duplicated_nor_requested_again() {
    let [leaf, mid, service]: [FileDescriptorProto; 3] =
        fixture(2).file.try_into().expect("three files");
    let mut resolution = super::FileResolution::default();

    resolution.absorb(vec![service]);
    let requested = resolution.next_pending().unwrap();
    assert_eq!(Some("dep/mid.proto"), requested.as_deref());
    resolution.absorb_fetched(requested.unwrap(), vec![mid.clone(), leaf.clone()]);
    resolution.absorb(vec![leaf, mid]);

    assert_eq!(None, resolution.next_pending().unwrap());
    let files = resolution.into_files();
    let names: Vec<&str> = files.iter().filter_map(|f| f.name.as_deref()).collect();
    assert_eq!(
        vec!["many/service.proto", "dep/mid.proto", "dep/leaf.proto"],
        names
    );
}

#[test]
fn a_file_answered_under_another_name_is_not_requested_again() {
    let mut resolution = super::FileResolution::default();
    let importer = |name: &str| file(name, "many", &["dep/mid.proto"], vec![], vec![]);

    resolution.absorb(vec![importer("many/a.proto")]);
    let requested = resolution.next_pending().unwrap().unwrap();
    resolution.absorb_fetched(
        requested,
        vec![file("dep/renamed.proto", "dep", &[], vec![], vec![])],
    );
    resolution.absorb(vec![importer("many/b.proto")]);

    assert_eq!(None, resolution.next_pending().unwrap());
}
