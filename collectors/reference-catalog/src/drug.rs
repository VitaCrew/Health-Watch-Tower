use serde_json::{json, Value};

const SOURCE: &str = "mfds_e_yak_eun_yo";
const SOURCE_URI: &str = "https://www.data.go.kr/data/15075057/openapi.do";
const LICENSE_URI: &str = "https://www.data.go.kr/ugs/selectPortalPolicyView.do";
const LICENSE_ID: &str = "data.go.kr:15075057:reuse-scope-no-restriction";

pub(crate) fn map_medication(row: &Value, retrieved_at: &str) -> Option<Value> {
    let source_id = row["itemSeq"].as_str()?.trim();
    let name = row["itemName"].as_str()?.trim();
    if source_id.is_empty() || name.is_empty() {
        return None;
    }
    Some(json!({
        "source": SOURCE,
        "source_id": source_id,
        "source_uri": SOURCE_URI,
        "license_id": LICENSE_ID,
        "license_uri": LICENSE_URI,
        "retrieved_at": retrieved_at,
        "name": name,
        "manufacturer": row["entpName"],
        "efficacy": row["efcyQesitm"],
        "directions": row["useMethodQesitm"],
        "warning": row["atpnWarnQesitm"],
        "cautions": row["atpnQesitm"],
        "interactions": row["intrcQesitm"],
        "side_effects": row["seQesitm"],
        "storage": row["depositMethodQesitm"],
    }))
}
