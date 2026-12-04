"""Validate deployment-candidate HTTP/MCP responses against declared consumer versions."""
import argparse
import json
import os
from pathlib import Path
import urllib.error
import urllib.request


def expect(actual, required, path="response"):
    if isinstance(required, dict):
        if not isinstance(actual, dict):
            raise ValueError(f"{path} is not an object")
        for key, value in required.items():
            if key not in actual:
                raise ValueError(f"{path}.{key} is missing")
            expect(actual[key], value, f"{path}.{key}")
    elif isinstance(required, list):
        if not isinstance(actual, list) or len(actual) != len(required):
            raise ValueError(f"{path} has a different array shape")
        for index, value in enumerate(required):
            expect(actual[index], value, f"{path}[{index}]")
    elif type(actual) is not type(required) or actual != required:
        raise ValueError(f"{path} does not match")


def verify(matrix, environment, request):
    required = matrix["environments"][environment]
    if not required or len({tuple(item) for item in required}) != len(required):
        raise ValueError("environment must list distinct deployed consumer versions")
    lookup = {}
    for entry in matrix["contracts"]:
        key = (entry["client"], entry["version"])
        if key in lookup:
            raise ValueError("duplicate consumer version")
        lookup[key] = entry["cases"]
    verified = []
    for client, version in required:
        cases = lookup.get((client, version))
        if not cases:
            raise ValueError(f"missing contract for {client} {version}")
        for case in cases:
            try:
                path = case["path"]
                if not path.startswith("/") or path.startswith("//"):
                    raise ValueError("expected a service-relative route")
                status, body = request(path, case.get("credential"), case.get("body"), case.get("headers", {}))
                if status != case["status"]:
                    raise ValueError(f"HTTP status {status} != {case['status']}")
                if "response" in case:
                    expect(body, case["response"])
            except (ValueError, OSError) as error:
                raise ValueError(f"{client} {version} / {case['name']}: {error}") from error
        verified.append({"client": client, "version": version, "cases": len(cases)})
    return verified


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--matrix", required=True, type=Path)
    parser.add_argument("--environment", required=True)
    parser.add_argument("--url", required=True)
    args = parser.parse_args()
    matrix = json.loads(args.matrix.read_text(encoding="utf-8"))

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *ignored):
            return None

    opener = urllib.request.build_opener(NoRedirect())

    def request(path, credential, body, inputs):
        headers = {"Accept": "application/json", **inputs}
        if credential:
            variable = matrix["credential_environment_variables"][credential]
            headers["Authorization"] = "Bearer " + os.environ[variable]
        data = None if body is None else json.dumps(body).encode()
        if data is not None:
            headers["Content-Type"] = "application/json"
        try:
            response = opener.open(urllib.request.Request(args.url.rstrip("/") + path, data, headers), timeout=8)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response) if response.headers.get_content_type() == "application/json" else None

    try:
        print(json.dumps({"environment": args.environment, "verified": verify(matrix, args.environment, request)}))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"contract verification failed: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
