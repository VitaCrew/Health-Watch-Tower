use serde_json::Value;

fn workflow() -> Value {
    serde_json::from_str(include_str!(
        "../../../docs/workflows/fitness-workout-confirmation.json"
    ))
    .expect("Fitness confirmation Workflow is valid JSON")
}

#[test]
fn approval_edit_is_the_only_set_list_saved_through_timetable() {
    let workflow = workflow();
    let confirm = &workflow["nodes"][1]["config"];
    assert_eq!(confirm["subject"]["target_sets"], 3);
    assert_eq!(confirm["subject"]["sets"].as_array().unwrap().len(), 3);

    let record = &workflow["nodes"][2]["config"];
    assert_eq!(record["args"]["tool"], "timetable_write");
    assert_eq!(
        record["args"]["arguments"]["operation"],
        "record_confirmed_workout"
    );
    assert_eq!(
        record["args"]["arguments"]["arguments"]["sets"],
        "=nodes.confirm.item.json.subject.sets"
    );
    assert_eq!(
        record["args"]["arguments"]["arguments"]["performed_at"],
        "=nodes.confirm.item.json.subject.scheduled_at"
    );
}

#[test]
fn workflow_identity_and_plan_version_reach_the_timetable_write() {
    let workflow = workflow();
    let record = &workflow["nodes"][2]["config"]["args"]["arguments"]["arguments"];
    assert_eq!(record["workflow_run_id"], "=run.id");
    let confirmed_set = &workflow["nodes"][1]["config"]["subject"]["sets"][0];
    assert_eq!(confirmed_set["plan_id"], "=inputs.fitness_plan_id");
    assert_eq!(
        confirmed_set["plan_revision"],
        "=inputs.fitness_plan_revision"
    );
    assert_eq!(record["sets"], "=nodes.confirm.item.json.subject.sets");
}

#[test]
fn unanswered_confirmation_has_no_fitness_or_hsm_write_edge() {
    let workflow = workflow();
    let confirm = &workflow["nodes"][1]["config"];
    assert_eq!(confirm["wait_mode"], "suspend");
    assert_eq!(
        confirm["metadata"]["no_response_policy"],
        "expire_workflow_run_without_fitness_or_hsm_write"
    );
    assert_eq!(workflow["edges"].as_array().unwrap().len(), 3);
    assert_eq!(workflow["edges"][1]["from_port"], "approved");
    assert_eq!(workflow["edges"][2]["from_port"], "rejected");
    assert!(!workflow["edges"]
        .as_array()
        .unwrap()
        .iter()
        .any(|edge| { edge["from_node"] == "confirm" && edge["from_port"] == "timeout" }));
}
