"""Local controls for disposable broker ingress acceptance tests."""

import socket
import subprocess
import time
from urllib.error import URLError


def reserve_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def await_value(read, condition, label, timeout=35):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = read()
            if condition(result):
                return result
        except (OSError, URLError, subprocess.CalledProcessError):
            pass
        time.sleep(0.3)
    raise AssertionError(label)


def create_bound_task(api, config, profile_key, role_fields, source_secret, target_secret):
    source, target = config["source"], config["targets"][0]
    source_profile = source[profile_key]
    source_endpoint = source_profile.pop("url")
    source_role = {field: source_profile.pop(field) for field in role_fields}
    target_endpoint = target.pop("url")
    source_login, target_login = (role.pop("username") for role in (source, target))
    source_id, target_id = config["pipelineId"] + "-source", config["pipelineId"] + "-writer"

    status, saved_source = api("/api/connections", "POST", {
        "id": source_id, "name": "Native source", "product": source["type"],
        "endpoint": source_endpoint, "username": source_login, "credential": source_secret,
        "roles": {"SOURCE": {profile_key: source_role}},
    })
    assert status == 201, (status, saved_source)
    status, saved_target = api("/api/connections", "POST", {
        "id": target_id, "name": "Native PostgreSQL writer", "product": "POSTGRESQL",
        "endpoint": target_endpoint, "username": target_login, "credential": target_secret,
        "roles": {"SINK": {}},
    })
    assert status == 201, (status, saved_target)
    status, tested = api("/api/connections/" + source_id + "/test", "POST", {
        "expectedRevision": saved_source["revision"], "role": "SOURCE",
    })
    assert status == 200 and tested["lastTest"]["status"] == "REACHABLE", (status, tested)
    bindings = {
        "source": {"id": source_id, "revision": saved_source["revision"]},
        "targets": {target["id"]: {"id": target_id, "revision": saved_target["revision"]}},
    }
    source_profile["url"] = source_endpoint
    status, inline = api("/api/v1/tasks", "POST", {"config": config, "bindings": bindings})
    assert status == 400 and inline["code"] == "CONNECTION_TASK_INLINE_ENDPOINT", (status, inline)
    del source_profile["url"]

    status, created = api("/api/v1/tasks", "POST", {"config": config, "bindings": bindings})
    assert status == 201, (status, created)
    path = "/api/v1/tasks/" + config["pipelineId"] + "/configuration/export"
    status, exported = api(path)
    assert status == 200, (status, exported)
    yaml = exported["yaml"]
    for private in (source_secret, target_secret, source_endpoint, target_endpoint, *source_role.values()):
        assert private not in yaml, "Managed source or target connection settings leaked into task export"
    assert saved_source["revision"] in yaml and saved_target["revision"] in yaml
    assert all(field + ":" not in yaml for field in role_fields)
    assert source_profile["queue"] in yaml
    return created
