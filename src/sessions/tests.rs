use super::*;
use std::{fs, os::unix::fs::PermissionsExt};
use tempfile::TempDir;

fn fixture(program: &str) -> (TempDir, String) {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("provider");
    fs::write(&p, program).unwrap();
    fs::set_permissions(&p, fs::Permissions::from_mode(0o700)).unwrap();
    (d, p.to_str().unwrap().to_owned())
}

#[test]
fn codex_exact_id_and_page_cursor_validation() {
    let (_d, exe) = fixture(
        r#"#!/usr/bin/env python3
import sys,json
for ln in sys.stdin:
 r=json.loads(ln);method=r['method']
 if 'id' not in r:continue
 if method=='initialize': data={}
 elif method=='thread/read': data={'thread':{'id':'00000000-0000-4000-8000-000000000001','cwd':'/tmp','status':{'type':'active'}}}
 elif method=='thread/list': data={'nextCursor':'same','data':[]}
 else:raise RuntimeError(method)
 print(json.dumps({'id':r['id'],'result':data}),flush=True)
"#,
    );
    let row = inspect(
        "codex",
        "00000000-0000-4000-8000-000000000001",
        Some(&exe),
        "saved",
    )
    .unwrap();
    assert_eq!(row["session"]["reported_status"], "active");
    assert_eq!(row["session"]["status"], "unknown");
    assert_eq!(row["session"]["runtime_observed"], false);
    assert!(
        inspect(
            "codex",
            "00000000-0000-4000-8000-000000000002",
            Some(&exe),
            "shared"
        )
        .is_err()
    );
    assert!(
        codex::list(&exe, "saved", None, None, 5)
            .unwrap_err()
            .contains("cursor")
    );
}

#[test]
fn claude_inventory_requires_unique_identity() {
    let (_d, exe) = fixture(
        r#"#!/bin/sh
test "$1" = agents && test "$2" = --json && test "$3" = --all || exit 2
printf '[{"name":"Demo","sessionId":"00000000-0000-4000-8000-000000000001","cwd":"/tmp"},{"name":"Another","sessionId":"00000000-0000-4000-8000-000000000001","cwd":"/tmp"}]'
"#,
    );
    let page = list_claude(&exe, None, Some("demo"), 10).unwrap();
    assert_eq!(page["sessions"].as_array().unwrap().len(), 1);
    assert!(
        inspect(
            "claude",
            "00000000-0000-4000-8000-000000000001",
            Some(&exe),
            "auto"
        )
        .unwrap_err()
        .contains("ambiguous")
    );
}
