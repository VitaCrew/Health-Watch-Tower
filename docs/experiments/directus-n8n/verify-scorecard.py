"""Verify the stored experimental assertions and recompute the comparison."""
import argparse
import json
from copy import deepcopy
from fractions import Fraction
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent
DOCS = ROOT.parents[1]
PRODUCTS = ("directus", "super_tower")
VALID_KINDS = {"E", "D", "0"}


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def at(data, path):
    for entry in path.split("."):
        data = data[int(entry)] if isinstance(data, list) else data[entry]
    return data


def verify(card):
    evidence = {key: read_json(ROOT / name) for key, name in card["evidence"].items()}
    for label, destination in card["refs"].values():
        if urlsplit(destination).scheme not in ("https", "http"):
            require((DOCS / destination.split("#", 1)[0]).is_file(), f"Missing evidence link: {label}")

    profiles = tuple(card["profiles"])
    require(len(card["axes"]) == 8, "Expected eight axes")
    for profile in profiles:
        require(sum(a["weights"][profile] for a in card["axes"]) == 100, f"Invalid weights: {profile}")

    checks = set()
    counts = {product: dict.fromkeys(VALID_KINDS, 0) for product in PRODUCTS}
    weighted = {profile: {p: Fraction(0) for p in PRODUCTS} for profile in profiles}
    for axis in card["axes"]:
        criteria = axis["criteria"]
        require(len(criteria) == 3, f"Expected three criteria: {axis['name']}")
        for product in PRODUCTS:
            points = 0
            for criterion in criteria:
                entry = criterion[product]
                kind = entry["kind"]
                require(kind in VALID_KINDS and entry["links"], f"Invalid grade: {criterion['title']}")
                require(all(link in card["refs"] for link in entry["links"]), f"Unknown reference: {criterion['title']}")
                require(kind != "E" or entry["checks"], f"Observed grade needs a check: {criterion['title']}")
                for key, field, expected in entry["checks"]:
                    value = at(evidence[key], field)
                    require(type(value) is type(expected) and value == expected,
                            f"{key}.{field}: expected {expected!r}, observed {value!r}")
                    checks.add((key, field))
                counts[product][kind] += 1
                points += kind != "0"
            for profile in profiles:
                weighted[profile][product] += Fraction(axis["weights"][profile] * points, len(criteria))

    raw = {p: n["E"] + n["D"] for p, n in counts.items()}
    formatted = {profile: {p: f"{float(n):.1f}" for p, n in values.items()} for profile, values in weighted.items()}
    require(raw == card["expected"]["raw"], "Raw scores changed")
    require(formatted == card["expected"]["profiles"], "Weighted scores changed")
    return {"unique_observation_checks": len(checks), "evidence_counts": counts,
            "raw_points": raw, "weighted_scores": formatted}


def licensed_projection(core):
    overlay = read_json(ROOT / "comparison-scorecard-licensed-overlay.json")
    licensed = deepcopy(core)
    matches = [
        criterion for axis in licensed["axes"] if axis["name"] == overlay["axis"]
        for criterion in axis["criteria"] if criterion["title"] == overlay["criterion"]
    ]
    require(len(matches) == 1, "Expected exactly one licensed criterion")
    require(matches[0]["directus"]["kind"] == overlay["previous_kind"] == "0",
            "Licensed projection expected an unawarded Core criterion")
    grade = overlay["directus"]
    require(grade["kind"] == "D" and not grade["checks"], "Licensed grade must be documentation-based")
    matches[0]["directus"] = grade
    licensed["refs"].update(overlay["refs"])
    licensed["expected"] = overlay["expected"]
    return {"scope": overlay["scope"], "evidence_scope": overlay["evidence_scope"],
            "changed_criterion": overlay["criterion"], **verify(licensed)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--licensed-directus", action="store_true", help="also calculate the licensed documentation projection")
    options = parser.parse_args()
    card = read_json(ROOT / "comparison-scorecard.json")
    report = verify(card)
    if options.licensed_directus:
        report = {"core_reference": report, "licensed_documentation_projection": licensed_projection(card)}
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
