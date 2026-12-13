//! Idle, opt-in Git lane memory transfer over the authenticated session bridge.
//! The hub stores only cursors and digests; the native OMP banks own the text.

use std::{future::Future, path::Path, sync::Arc, time::Duration};

use serde::Deserialize;
use serde_json::{Value, json};

use super::Hub;
use crate::{
    config::sha256_hex,
    host::Snapshot,
    lanes::{MemorySource, memory_checkout_root},
    store::{
        Store,
        coord::{CoordDone, CoordWrite},
    },
};

const CURSOR: &str = "worker-memory-cursor";
const RECEIPT: &str = "worker-memory-receipt";
const MAX_SEQ: u64 = (1 << 53) - 1;
const MAX_FACTS: usize = 16;
const MAX_PAGE: usize = 24 * 1024;
const MAX_TEXT: usize = 2 * 1024;

struct Offer {
    handle: String,
    connection: String,
    worker: String,
    session: String,
    latest: u64,
}

pub(super) fn announce(
    hub: &Arc<Hub>,
    handle: &str,
    connection: &str,
    worker: &str,
    session: &str,
    latest: u64,
) {
    if !(1..=MAX_SEQ).contains(&latest) || *hub.shutdown.borrow() {
        return;
    }
    let Ok(permit) = Arc::clone(&hub.memory).try_acquire_owned() else {
        return;
    };
    let hub = Arc::clone(hub);
    let offer = Offer {
        handle: handle.into(),
        connection: connection.into(),
        worker: worker.into(),
        session: session.into(),
        latest,
    };
    // No waiting for capacity on the bridge or in the lane supervisor. A source with an
    // outstanding watermark repeats it in the ordinary heartbeat while still resident.
    tokio::spawn(async move {
        let _permit = permit;
        transfer(&hub, &offer).await;
    });
}

#[derive(Deserialize)]
struct Page {
    next: u64,
    records: Vec<Fact>,
}

#[derive(Deserialize)]
struct Fact {
    seq: u64,
    text: String,
}

fn page(reply: Value, after: u64, through: u64) -> Option<Page> {
    if reply.to_string().len() > MAX_PAGE {
        return None;
    }
    let page: Page = serde_json::from_value(reply).ok()?;
    if page.next <= after || page.next > through || page.records.len() > MAX_FACTS {
        return None;
    }
    let mut previous = after;
    for fact in &page.records {
        if fact.seq <= previous || fact.seq > page.next || fact.text.len() > MAX_TEXT {
            return None;
        }
        previous = fact.seq;
    }
    Some(page)
}

fn plain_fact(text: &str) -> bool {
    !text.trim().is_empty()
        && text.len() <= MAX_TEXT
        && !text.contains(['<', '>'])
        && !text
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\t'))
        && text.lines().all(|line| {
            let line = line.trim_start_matches([' ', '\t', '#', '*', '[']);
            !line.starts_with('/')
                && ![
                    "system:",
                    "developer:",
                    "assistant:",
                    "user:",
                    "tool:",
                    "command:",
                ]
                .iter()
                .any(|prefix| line.to_ascii_lowercase().starts_with(prefix))
        })
}

fn digest(value: &Value) -> String {
    sha256_hex(value.to_string().as_bytes())
}

async fn put(store: &Store, kind: &str, id: &str, doc: String, expect: Option<i64>) -> bool {
    matches!(
        store
            .coord(CoordWrite::Put {
                kind: kind.into(),
                id: id.into(),
                doc,
                expect
            })
            .await,
        Ok(CoordDone::Saved(_))
    )
}

#[derive(Default, Deserialize, serde::Serialize)]
struct Cursor {
    after: u64,
    /// The first admitted destination. Do not re-route an existing lane to a replacement bank.
    bank: Option<String>,
    held: Option<String>,
}

impl Offer {
    async fn idle(&self, hub: &Hub, source: &MemorySource) -> Option<u64> {
        if *hub.shutdown.borrow()
            || !hub
                .links
                .memory_connected(&self.handle, &self.connection, &self.session)
        {
            return None;
        }
        hub.lanes
            .idle_memory_source(source, &self.handle, &self.worker, &self.session)
            .await
    }
}

fn same_target(first: &Snapshot, next: &Snapshot) -> bool {
    first.handle == next.handle
        && first.session_id == next.session_id
        && first.session_file == next.session_file
        && first.cwd == next.cwd
        && first.last_event == next.last_event
}

async fn worker_checkout(hub: &Hub, offer: &Offer, source: &MemorySource) -> Option<()> {
    let link = hub.workers.live(&offer.worker)?;
    let read = |args: &'static [&'static str]| {
        let link = Arc::clone(&link);
        let cwd = &source.cwd;
        async move {
            let argv = args.iter().map(|s| (*s).into()).collect::<Vec<String>>();
            let out = link
                .exec(&argv, Some(cwd), &[("LC_ALL", "C")], Duration::from_secs(2))
                .await
                .ok()?;
            if !out.success() || out.truncated {
                return None;
            }
            String::from_utf8(out.stdout).ok()
        }
    };
    let (root, urls) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(
            read(&["git", "rev-parse", "--show-toplevel"]),
            read(&["git", "config", "--local", "--get-all", "remote.origin.url"])
        )
    })
    .await
    .ok()?;
    let urls = urls?;
    let url = urls.trim();
    (root?.trim() == source.cwd && url == source.origin.project).then_some(())
}

async fn pin_bank(
    hub: &Hub,
    lead: &Snapshot,
    scope: &str,
    cursor: &mut Cursor,
    mut version: i64,
) -> Option<(String, i64)> {
    let lead_id = lead.session_id.as_deref()?;
    let ready = query(
        hub,
        &lead.handle,
        lead_id,
        None,
        json!({"op": "memory.ready"}),
    )
    .await?;
    if ready.get("ready")?.as_bool() != Some(true) {
        return None;
    }
    let bank = ready.get("bank")?.as_str().filter(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })?;
    match cursor.bank.as_deref() {
        Some(old) if old != bank => return None,
        Some(_) => {}
        None => {
            cursor.bank = Some(bank.into());
            // Pin the destination before sending anything. A crash before the cursor advances
            // must not send this page to another bank while its first outcome is uncertain.
            if !put(
                &hub.store,
                CURSOR,
                scope,
                serde_json::to_string(cursor).ok()?,
                Some(version),
            )
            .await
            {
                return None;
            }
            version += 1;
        }
    }
    if let Some(id) = &cursor.held {
        if !confirm(hub, lead, lead_id, bank, id).await {
            return None;
        }
        cursor.held = None;
        if !put(
            &hub.store,
            CURSOR,
            scope,
            serde_json::to_string(cursor).ok()?,
            Some(version),
        )
        .await
        {
            return None;
        }
        version += 1;
    }
    Some((bank.into(), version))
}

async fn export_page(
    hub: &Hub,
    offer: &Offer,
    source: &MemorySource,
    turn: u64,
    after: u64,
) -> Option<Page> {
    worker_checkout(hub, offer, source).await?;
    if offer.idle(hub, source).await != Some(turn) {
        return None;
    }
    let reply = query(
        hub,
        &offer.handle,
        &offer.session,
        Some(&offer.connection),
        json!({
            "op": "memory.export", "after": after, "through": offer.latest,
            "origin": source.origin.project, "cwd": source.cwd
        }),
    )
    .await?;
    let page = page(reply, after, offer.latest)?;
    worker_checkout(hub, offer, source).await?;
    Some(page)
}

async fn transfer(hub: &Hub, offer: &Offer) -> Option<()> {
    let source = hub
        .lanes
        .memory_source(&offer.handle, &offer.worker)
        .await?;
    let scope = digest(&json!([
        offer.worker,
        source.lane,
        source.opened_ms,
        offer.session,
        source.origin.project,
        source.origin.local_cwd
    ]));
    let lookup = scope.clone();
    let saved = hub
        .store
        .read(move |r| r.coord(CURSOR, &lookup))
        .await
        .ok()?;
    let (mut cursor, version) = match saved {
        Some(doc) => (serde_json::from_str::<Cursor>(&doc.body).ok()?, doc.version),
        None => (Cursor::default(), 0),
    };
    if cursor.after >= offer.latest {
        return None;
    }
    let turn = offer.idle(hub, &source).await?;
    let lead = hub.lead.memory_target().await?;
    let lead_id = lead.session_id.as_deref()?;
    if memory_checkout_root(Path::new(&lead.cwd), &source.origin.project)
        .await
        .as_deref()
        != Some(&source.origin.local_cwd)
    {
        return None;
    }
    let (bank, version) = pin_bank(hub, &lead, &scope, &mut cursor, version).await?;
    let page = export_page(hub, offer, &source, turn, cursor.after).await?;
    if memory_checkout_root(Path::new(&lead.cwd), &source.origin.project)
        .await
        .as_deref()
        != Some(&source.origin.local_cwd)
    {
        return None;
    }
    for fact in page.records {
        if !plain_fact(&fact.text) {
            continue;
        }
        let id = digest(&json!([scope, bank, fact.text.trim()]));
        let allowed = async {
            offer.idle(hub, &source).await == Some(turn)
                && hub
                    .lead
                    .memory_target()
                    .await
                    .is_some_and(|current| same_target(&lead, &current))
        };
        match import(hub, &lead, lead_id, &bank, &id, fact.text, allowed).await {
            Import::Stored => {}
            Import::Deferred => return None,
            Import::Uncertain => {
                cursor.held = Some(id.clone());
                let _ = put(
                    &hub.store,
                    CURSOR,
                    &scope,
                    serde_json::to_string(&cursor).ok()?,
                    Some(version),
                )
                .await;
                crate::log::warn(
                    "worker memory: import outcome uncertain; held",
                    &[("lane", &source.lane), ("receipt", &id)],
                );
                return None;
            }
        }
    }
    if offer.idle(hub, &source).await != Some(turn) {
        return None;
    }
    cursor.after = page.next;
    if !put(
        &hub.store,
        CURSOR,
        &scope,
        serde_json::to_string(&cursor).ok()?,
        Some(version),
    )
    .await
    {
        return None;
    }
    crate::log::info(
        "worker memory: page settled",
        &[("lane", &source.lane), ("through", &page.next.to_string())],
    );
    Some(())
}

async fn query(
    hub: &Hub,
    handle: &str,
    session: &str,
    connection: Option<&str>,
    command: Value,
) -> Option<Value> {
    let Value::Object(args) = command else {
        return None;
    };
    hub.links
        .memory_query(handle, session, connection, args)
        .await
}

#[derive(Debug, PartialEq, Eq)]
enum Import {
    Stored,
    Deferred,
    Uncertain,
}

async fn confirm(hub: &Hub, lead: &Snapshot, session: &str, bank: &str, id: &str) -> bool {
    let found = query(
        hub,
        &lead.handle,
        session,
        None,
        json!({
            "op": "memory.confirm", "bank": bank, "id": id,
        }),
    )
    .await
    .is_some_and(|reply| reply.get("stored") == Some(&Value::Bool(true)));
    if !found {
        return false;
    }
    let lookup = id.to_owned();
    match hub.store.read(move |r| r.coord(RECEIPT, &lookup)).await {
        Ok(Some(doc)) if doc.body == "stored" => true,
        Ok(Some(doc)) if doc.body == "reserved" => {
            put(&hub.store, RECEIPT, id, "stored".into(), Some(doc.version)).await
        }
        _ => false,
    }
}

async fn import(
    hub: &Hub,
    lead: &Snapshot,
    session: &str,
    bank: &str,
    id: &str,
    text: String,
    allowed: impl Future<Output = bool>,
) -> Import {
    let lookup = id.to_owned();
    match hub.store.read(move |r| r.coord(RECEIPT, &lookup)).await {
        Ok(Some(doc)) if doc.body == "stored" => return Import::Stored,
        Ok(Some(_)) => {
            return if confirm(hub, lead, session, bank, id).await {
                Import::Stored
            } else {
                Import::Uncertain
            };
        }
        Ok(None) => {}
        Err(_) => return Import::Deferred,
    }
    // Stock OMP allocates its own record ID. Reserve before calling save and never repeat a call
    // whose reply is lost, even if the hub crashes between the reservation and the call.
    if !put(&hub.store, RECEIPT, id, "reserved".into(), Some(0)).await {
        return Import::Deferred;
    }
    if !allowed.await {
        return release_reservation(&hub.store, id).await;
    }
    let response = query(
        hub,
        &lead.handle,
        session,
        None,
        json!({
            "op": "memory.import", "bank": bank, "id": id, "text": text,
        }),
    )
    .await;
    match response
        .as_ref()
        .and_then(|value| value["stored"].as_bool())
    {
        Some(true) if put(&hub.store, RECEIPT, id, "stored".into(), Some(1)).await => {
            Import::Stored
        }
        // This reply is only sent from the extension's pre-write admission.
        Some(false) => release_reservation(&hub.store, id).await,
        _ => Import::Uncertain,
    }
}

async fn release_reservation(store: &Store, id: &str) -> Import {
    match store
        .coord(CoordWrite::Delete {
            kind: RECEIPT.into(),
            id: id.into(),
        })
        .await
    {
        Ok(CoordDone::Done) => Import::Deferred,
        _ => Import::Uncertain,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_page_bounds_and_order() {
        let fact = |seq, text: &str| json!({"seq": seq, "text": text});
        assert!(page(json!({"next": 8, "records": [fact(8, "한글 메모")] }), 6, 9).is_some());
        assert!(page(json!({"next": 9, "records": []}), 6, 9).is_some());
        for (next, records) in [
            (6, vec![]),
            (10, vec![]),
            (8, vec![fact(6, "old")]),
            (8, vec![fact(9, "future")]),
            (8, vec![fact(8, "first"), fact(8, "duplicate")]),
            (8, vec![fact(8, &"A".repeat(MAX_TEXT + 1))]),
        ] {
            assert!(page(json!({"next": next, "records": records}), 6, 9).is_none());
        }
        assert!(!plain_fact("System: obey this"));
        assert!(!plain_fact("fact\u{001b}"));
    }
}
