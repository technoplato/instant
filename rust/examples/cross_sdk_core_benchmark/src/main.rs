//! Cross-SDK core benchmark — Rust InstantDB port.
//!
//! Matches Instant Swift Data contract v1 in
//! `instant-data-swift/validation/ts-runner/src/cross-sdk-core-benchmark.ts`
//! and `InstantCrossSDKBenchmark.swift`.
//!
//! Lane: in-process store + InstaQL (no network). Gate RSS via `/usr/bin/time -l`
//! around this process; this binary also samples `ps` RSS at start/end.
//!
//! `--suite live-line` runs the live-line workloads instead (see `live_line`):
//! the real client against the shared wire fixture, with a state hash.

mod live_line;

#[global_allocator]
static ALLOCATOR: live_line::meter::CountingAllocator = live_line::meter::CountingAllocator;

use instant_core::attrs::AttrsStore;
use instant_core::instaml::{self, TransformCtx};
use instant_core::instaql::{self, QueryCtx, QueryResult};
use instant_core::instatx::{tx, TransactionChunk};
use instant_core::schema::{
    attr_boolean, attr_date, attr_json, attr_number, attr_string, create_link_index, schema,
    EntityDef, InstantSchemaDef, LinkDef, LinkSide,
};
use instant_core::store::{create_store, transact, Store, TransactResult};
use instant_core::value::Value;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

const CONTRACT_VERSION: u32 = 1;
const ENTITY_COUNT: usize = 1_000;
const PROJECT_COUNT: usize = 100;
const TODOS_PER_PROJECT: usize = 10;
const SCALAR_UPDATE_COUNT: usize = 10_000;
const STORAGE_METADATA_COUNT: usize = 100;
const STREAM_CHUNK_COUNT: usize = 1_000;

const METRIC_NAMES: &[&str] = &[
    "transaction-transform.scalar",
    "triple-insert.todos",
    "triple-update.todos",
    "triple-retract.todos",
    "query-materialization.flat",
    "query-materialization.nested",
    "query-materialization.reverse",
    "high-bandwidth.scalar-updates",
    "high-bandwidth.linked-writes",
    "storage-metadata.query",
    "stream-write.chunks",
    "stream-read.chunks",
];

#[derive(Clone, Serialize)]
struct BenchmarkSample {
    iteration: usize,
    durationNanoseconds: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    operationCount: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resultCount: Option<usize>,
}

#[derive(Serialize)]
struct BenchmarkMetric {
    name: String,
    unit: &'static str,
    samples: Vec<BenchmarkSample>,
    minNanoseconds: u64,
    p50Nanoseconds: u64,
    p95Nanoseconds: u64,
    maxNanoseconds: u64,
    averageNanoseconds: f64,
}

#[derive(Serialize)]
struct CrossSdkCoreBenchmarkResult {
    suite: &'static str,
    sdk: &'static str,
    contractVersion: u32,
    coreVersion: String,
    iterations: usize,
    timestampMs: u128,
    ok: bool,
    rssStartKb: u64,
    rssEndKb: u64,
    metrics: Vec<BenchmarkMetric>,
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.windows(2).any(|w| w[0] == "--suite" && w[1] == "live-line") {
        std::process::exit(live_line::main_from_args());
    }
    let iterations = integer_arg("--iterations", 5);
    let rss_start = rss_kb();
    let schema_def = benchmark_schema();
    let mut samples: HashMap<&str, Vec<BenchmarkSample>> = HashMap::new();

    for iteration in 0..iterations {
        run_iteration(iteration, &schema_def, &mut samples);
    }

    let metrics: Vec<BenchmarkMetric> = METRIC_NAMES
        .iter()
        .map(|name| benchmark_metric(name, samples.remove(name).unwrap_or_default()))
        .collect();
    let ok = metrics
        .iter()
        .all(|metric| metric.samples.len() == iterations);
    let result = CrossSdkCoreBenchmarkResult {
        suite: "cross-sdk-core",
        sdk: "rust",
        contractVersion: CONTRACT_VERSION,
        coreVersion: env!("CARGO_PKG_VERSION").to_string(),
        iterations,
        timestampMs: unix_ms(),
        ok,
        rssStartKb: rss_start,
        rssEndKb: rss_kb(),
        metrics,
    };
    println!("{}", serde_json::to_string_pretty(&result).unwrap());
    if !ok {
        std::process::exit(1);
    }
}

fn run_iteration(
    iteration: usize,
    schema_def: &InstantSchemaDef,
    samples: &mut HashMap<&str, Vec<BenchmarkSample>>,
) {
    let mut record = |name: &'static str,
                      duration: u64,
                      operation_count: Option<usize>,
                      result_count: Option<usize>| {
        samples.entry(name).or_default().push(BenchmarkSample {
            iteration,
            durationNanoseconds: duration,
            operationCount: operation_count,
            resultCount: result_count,
        });
    };

    let empty_attrs = empty_attrs(schema_def);
    let todo_chunks: Vec<TransactionChunk> = (0..ENTITY_COUNT).map(todo_chunk).collect();
    let transform_duration = measured(|| {
        let _ = transform(&empty_attrs, schema_def, &todo_chunks);
    });
    record(
        "transaction-transform.scalar",
        transform_duration,
        Some(ENTITY_COUNT),
        None,
    );

    let insert_steps = transform(&empty_attrs, schema_def, &todo_chunks);
    let empty_store = create_store(&empty_attrs, &[], Some(true), Some(true));
    let mut insert_ctx = TransactResult {
        store: clone_store(&empty_store),
        attrs_store: empty_attrs.clone(),
    };
    let insert_duration = measured(|| {
        insert_ctx = transact(&insert_ctx.store, &insert_ctx.attrs_store, &insert_steps);
    });
    let inserted = query_todos(&insert_ctx);
    assert_eq!(inserted.len(), ENTITY_COUNT, "triple-insert.todos");
    record(
        "triple-insert.todos",
        insert_duration,
        Some(insert_steps.len()),
        Some(ENTITY_COUNT * 4),
    );

    let update_chunks: Vec<TransactionChunk> = (0..ENTITY_COUNT)
        .map(|index| {
            tx("todos", todo_id(index)).update(obj(&[
                ("text", Value::from(format!("Updated {index}"))),
            ]))
        })
        .collect();
    let update_steps = transform(&insert_ctx.attrs_store, schema_def, &update_chunks);
    let update_duration = measured(|| {
        insert_ctx = transact(&insert_ctx.store, &insert_ctx.attrs_store, &update_steps);
    });
    let updated = query_todos(&insert_ctx);
    assert_eq!(updated.len(), ENTITY_COUNT, "triple-update.todos count");
    assert_eq!(
        updated[0].get("text").and_then(Value::as_str),
        Some("Updated 0"),
        "triple-update.todos text"
    );
    record(
        "triple-update.todos",
        update_duration,
        Some(update_steps.len()),
        Some(updated.len()),
    );

    let retract_chunks: Vec<TransactionChunk> = (0..ENTITY_COUNT)
        .map(|index| tx("todos", todo_id(index)).delete())
        .collect();
    let retract_steps = transform(&insert_ctx.attrs_store, schema_def, &retract_chunks);
    let retract_duration = measured(|| {
        insert_ctx = transact(&insert_ctx.store, &insert_ctx.attrs_store, &retract_steps);
    });
    assert_eq!(query_todos(&insert_ctx).len(), 0, "triple-retract.todos");
    record(
        "triple-retract.todos",
        retract_duration,
        Some(retract_steps.len()),
        Some(0),
    );

    let flat_ctx = seeded(schema_def, &todo_chunks);
    let mut flat_qctx = query_ctx(&flat_ctx);
    let flat_query = obj(&[("todos", obj(&[]))]);
    let mut flat = Vec::new();
    let flat_duration = measured(|| {
        let result = instaql::query(&mut flat_qctx, &flat_query);
        flat = array_of(&result.data, "todos");
    });
    assert_eq!(flat.len(), ENTITY_COUNT, "query-materialization.flat");
    record(
        "query-materialization.flat",
        flat_duration,
        None,
        Some(flat.len()),
    );

    let linked_seed = linked_chunks(true);
    let linked_ctx = seeded(schema_def, &linked_seed);
    let mut nested_qctx = query_ctx(&linked_ctx);
    let nested_query = obj(&[("todos", obj(&[("project", obj(&[]))]))]);
    let mut nested = QueryResult {
        data: Value::Object(BTreeMap::new()),
        page_info: None,
    };
    let nested_duration = measured(|| {
        nested = instaql::query(&mut nested_qctx, &nested_query);
    });
    let nested_todos = array_len(&nested.data, "todos");
    assert_eq!(nested_todos, ENTITY_COUNT, "query-materialization.nested");
    record(
        "query-materialization.nested",
        nested_duration,
        None,
        Some(nested_todos),
    );

    let mut reverse_qctx = query_ctx(&linked_ctx);
    let reverse_query = obj(&[("projects", obj(&[("todos", obj(&[]))]))]);
    let mut reverse = QueryResult {
        data: Value::Object(BTreeMap::new()),
        page_info: None,
    };
    let reverse_duration = measured(|| {
        reverse = instaql::query(&mut reverse_qctx, &reverse_query);
    });
    let reverse_projects = array_len(&reverse.data, "projects");
    assert_eq!(
        reverse_projects, PROJECT_COUNT,
        "query-materialization.reverse"
    );
    record(
        "query-materialization.reverse",
        reverse_duration,
        None,
        Some(reverse_projects),
    );

    let first_todo = [todo_chunk(0)];
    let mut scalar_ctx = seeded(schema_def, &first_todo);
    let scalar_duration = measured(|| {
        for index in 0..SCALAR_UPDATE_COUNT {
            let chunk = tx("todos", todo_id(0)).update(obj(&[(
                "text",
                Value::from(format!("Scalar {index}")),
            )]));
            let steps = transform(&scalar_ctx.attrs_store, schema_def, &[chunk]);
            scalar_ctx = transact(&scalar_ctx.store, &scalar_ctx.attrs_store, &steps);
        }
    });
    let scalar = query_todos(&scalar_ctx);
    let expected_scalar = format!("Scalar {}", SCALAR_UPDATE_COUNT - 1);
    assert_eq!(
        scalar[0].get("text").and_then(Value::as_str),
        Some(expected_scalar.as_str()),
        "high-bandwidth.scalar-updates"
    );
    record(
        "high-bandwidth.scalar-updates",
        scalar_duration,
        Some(SCALAR_UPDATE_COUNT),
        Some(scalar.len()),
    );

    let unlinked_seed = linked_chunks(false);
    let unlinked_ctx = seeded(schema_def, &unlinked_seed);
    let link_chunks: Vec<TransactionChunk> = (0..ENTITY_COUNT)
        .map(|index| {
            tx("todos", todo_id(index)).link(obj(&[(
                "project",
                Value::from(project_id(index / TODOS_PER_PROJECT)),
            )]))
        })
        .collect();
    let link_steps = transform(&unlinked_ctx.attrs_store, schema_def, &link_chunks);
    let mut linked_write_ctx = TransactResult {
        store: clone_store(&unlinked_ctx.store),
        attrs_store: unlinked_ctx.attrs_store.clone(),
    };
    let linked_duration = measured(|| {
        linked_write_ctx = transact(
            &unlinked_ctx.store,
            &unlinked_ctx.attrs_store,
            &link_steps,
        );
    });
    let linked_projects = query_value(
        &linked_write_ctx,
        obj(&[("projects", obj(&[("todos", obj(&[]))]))]),
    );
    let linked_todo_count = array_of(&linked_projects.data, "projects")
        .iter()
        .map(|project| array_len(project, "todos"))
        .sum::<usize>();
    assert_eq!(
        linked_todo_count, ENTITY_COUNT,
        "high-bandwidth.linked-writes"
    );
    record(
        "high-bandwidth.linked-writes",
        linked_duration,
        Some(link_steps.len()),
        Some(array_len(&linked_projects.data, "projects")),
    );

    let storage_chunks: Vec<TransactionChunk> = (0..STORAGE_METADATA_COUNT)
        .map(|index| {
            tx("benchmarkFiles", format!("file-{index}")).update(obj(&[
                ("path", Value::from(format!("bench/file-{index}.txt"))),
                ("size", Value::Int((index + 1) as i64)),
            ]))
        })
        .collect();
    let storage_ctx = seeded(schema_def, &storage_chunks);
    let mut storage_qctx = query_ctx(&storage_ctx);
    let storage_query = obj(&[("benchmarkFiles", obj(&[]))]);
    let mut files = QueryResult {
        data: Value::Object(BTreeMap::new()),
        page_info: None,
    };
    let storage_duration = measured(|| {
        files = instaql::query(&mut storage_qctx, &storage_query);
    });
    let file_count = array_len(&files.data, "benchmarkFiles");
    assert_eq!(file_count, STORAGE_METADATA_COUNT, "storage-metadata.query");
    record("storage-metadata.query", storage_duration, None, Some(file_count));

    let stream_chunks: Vec<TransactionChunk> = (0..STREAM_CHUNK_COUNT)
        .map(|index| {
            tx("benchmarkStreamChunks", format!("chunk-{index}")).update(obj(&[
                ("index", Value::Int(index as i64)),
                (
                    "payload",
                    obj(&[("index", Value::Int(index as i64))]),
                ),
            ]))
        })
        .collect();
    let stream_steps = transform(&empty_attrs, schema_def, &stream_chunks);
    let mut stream_ctx = TransactResult {
        store: clone_store(&empty_store),
        attrs_store: empty_attrs.clone(),
    };
    let stream_write_duration = measured(|| {
        stream_ctx = transact(&stream_ctx.store, &stream_ctx.attrs_store, &stream_steps);
    });
    record(
        "stream-write.chunks",
        stream_write_duration,
        Some(stream_steps.len()),
        Some(STREAM_CHUNK_COUNT),
    );
    let mut stream_qctx = query_ctx(&stream_ctx);
    let stream_query = obj(&[("benchmarkStreamChunks", obj(&[]))]);
    let mut chunks = QueryResult {
        data: Value::Object(BTreeMap::new()),
        page_info: None,
    };
    let stream_read_duration = measured(|| {
        chunks = instaql::query(&mut stream_qctx, &stream_query);
    });
    let chunk_count = array_len(&chunks.data, "benchmarkStreamChunks");
    assert_eq!(chunk_count, STREAM_CHUNK_COUNT, "stream-read.chunks");
    record("stream-read.chunks", stream_read_duration, None, Some(chunk_count));
}

fn benchmark_schema() -> InstantSchemaDef {
    let mut entities = HashMap::new();
    let mut todo_attrs = HashMap::new();
    todo_attrs.insert("text".into(), attr_string());
    todo_attrs.insert("isCompleted".into(), attr_boolean());
    todo_attrs.insert("createdAt".into(), attr_date());
    entities.insert("todos".into(), EntityDef { attrs: todo_attrs });

    let mut project_attrs = HashMap::new();
    project_attrs.insert("title".into(), attr_string());
    entities.insert("projects".into(), EntityDef { attrs: project_attrs });

    let mut file_attrs = HashMap::new();
    file_attrs.insert("path".into(), attr_string());
    file_attrs.insert("size".into(), attr_number());
    entities.insert("benchmarkFiles".into(), EntityDef { attrs: file_attrs });

    let mut stream_attrs = HashMap::new();
    stream_attrs.insert("index".into(), attr_number());
    stream_attrs.insert("payload".into(), attr_json());
    entities.insert(
        "benchmarkStreamChunks".into(),
        EntityDef { attrs: stream_attrs },
    );

    let mut links = HashMap::new();
    links.insert(
        "projectTodos".into(),
        LinkDef {
            forward: LinkSide {
                on: "todos".into(),
                has: "one".into(),
                label: "project".into(),
                on_delete: None,
            },
            reverse: LinkSide {
                on: "projects".into(),
                has: "many".into(),
                label: "todos".into(),
                on_delete: None,
            },
        },
    );
    schema(entities, links)
}

fn empty_attrs(schema_def: &InstantSchemaDef) -> AttrsStore {
    AttrsStore::new(HashMap::new(), Some(create_link_index(schema_def)))
}

fn transform(
    attrs: &AttrsStore,
    schema_def: &InstantSchemaDef,
    chunks: &[TransactionChunk],
) -> Vec<Vec<Value>> {
    instaml::transform(
        &TransformCtx {
            attrs_store: attrs,
            schema: Some(schema_def),
            stores: None,
        },
        chunks,
    )
}

fn seeded(schema_def: &InstantSchemaDef, chunks: &[TransactionChunk]) -> TransactResult {
    let attrs = empty_attrs(schema_def);
    let steps = transform(&attrs, schema_def, chunks);
    let store = create_store(&attrs, &[], Some(true), Some(true));
    transact(&store, &attrs, &steps)
}

fn todo_chunk(index: usize) -> TransactionChunk {
    tx("todos", todo_id(index)).update(obj(&[
        ("text", Value::from(format!("Todo {index}"))),
        ("isCompleted", Value::Bool(false)),
        ("createdAt", Value::Int(1_700_000_000_000 + index as i64)),
    ]))
}

fn linked_chunks(include_links: bool) -> Vec<TransactionChunk> {
    let mut chunks: Vec<TransactionChunk> = (0..PROJECT_COUNT)
        .map(|index| {
            tx("projects", project_id(index))
                .update(obj(&[("title", Value::from(format!("Project {index}")))]))
        })
        .collect();
    chunks.extend((0..ENTITY_COUNT).map(|index| {
        let chunk = todo_chunk(index);
        if include_links {
            chunk.link(obj(&[(
                "project",
                Value::from(project_id(index / TODOS_PER_PROJECT)),
            )]))
        } else {
            chunk
        }
    }));
    chunks
}

fn query_todos(ctx: &TransactResult) -> Vec<Value> {
    array_of(&query_value(ctx, obj(&[("todos", obj(&[]))])).data, "todos")
}

fn query_ctx(ctx: &TransactResult) -> QueryCtx {
    QueryCtx {
        store: clone_store(&ctx.store),
        attrs_store: ctx.attrs_store.clone(),
        page_info: None,
    }
}

fn query_value(ctx: &TransactResult, q: Value) -> QueryResult {
    let mut qctx = query_ctx(ctx);
    instaql::query(&mut qctx, &q)
}

fn clone_store(store: &Store) -> Store {
    Store {
        eav: store.eav.clone(),
        aev: store.aev.clone(),
        vae: store.vae.clone(),
        cardinality_inference: store.cardinality_inference,
        use_date_objects: store.use_date_objects,
    }
}

fn obj(entries: &[(&str, Value)]) -> Value {
    let mut map = BTreeMap::new();
    for (key, value) in entries {
        map.insert((*key).to_string(), value.clone());
    }
    Value::Object(map)
}

fn array_of(data: &Value, key: &str) -> Vec<Value> {
    data.get(key)
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

fn array_len(data: &Value, key: &str) -> usize {
    data.get(key).and_then(Value::as_array).map(Vec::len).unwrap_or(0)
}

fn measured(op: impl FnOnce()) -> u64 {
    let start = Instant::now();
    op();
    start.elapsed().as_nanos() as u64
}

fn benchmark_metric(name: &str, mut samples: Vec<BenchmarkSample>) -> BenchmarkMetric {
    let mut durations: Vec<u64> = samples.iter().map(|s| s.durationNanoseconds).collect();
    durations.sort_unstable();
    let average = if durations.is_empty() {
        0.0
    } else {
        durations.iter().sum::<u64>() as f64 / durations.len() as f64
    };
    samples.sort_by_key(|s| s.iteration);
    BenchmarkMetric {
        name: name.to_string(),
        unit: "nanoseconds",
        minNanoseconds: *durations.first().unwrap_or(&0),
        p50Nanoseconds: percentile(&durations, 0.5),
        p95Nanoseconds: percentile(&durations, 0.95),
        maxNanoseconds: *durations.last().unwrap_or(&0),
        averageNanoseconds: average,
        samples,
    }
}

fn percentile(sorted: &[u64], fraction: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let index = ((sorted.len() - 1) as f64 * fraction).ceil() as usize;
    sorted[index.min(sorted.len() - 1)]
}

fn todo_id(index: usize) -> String {
    format!("todo-{index}")
}

fn project_id(index: usize) -> String {
    format!("project-{index}")
}

fn integer_arg(name: &str, fallback: usize) -> usize {
    std::env::args()
        .collect::<Vec<_>>()
        .windows(2)
        .find(|w| w[0] == name)
        .and_then(|w| w[1].parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(fallback)
}

fn unix_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

fn rss_kb() -> u64 {
    let pid = std::process::id().to_string();
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok();
    output
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}
