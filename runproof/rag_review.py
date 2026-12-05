"""Apply a versioned rubric to human reviews of saved campus RAG outputs."""

from .manifest import json_sha256

SCORER_VERSION = "campus-rag-v1"
GROUPED_SCORER_VERSION = "campus-rag-v2"


def _nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def _doc_ids(value):
    return (isinstance(value, list) and all(type(doc_id) is int and doc_id > 0 for doc_id in value)
            and len(set(value)) == len(value))


def validate_rag_reference(reference, snapshot):
    manifest = snapshot["manifest"]
    if (not isinstance(reference, dict)
            or reference.keys() != {"scorer_version", "dataset_version", "corpus_version", "expected_outputs"}):
        raise ValueError("RAG reference requires scorer_version, dataset_version, corpus_version and expected_outputs")
    version = reference["scorer_version"]
    if version not in (SCORER_VERSION, GROUPED_SCORER_VERSION) or manifest["scorer_version"] != version:
        raise ValueError("RAG grading requires matching campus-rag-v1 or campus-rag-v2 versions")
    if reference["dataset_version"] != manifest["dataset_version"] or not _nonempty(reference["corpus_version"]):
        raise ValueError("RAG reference requires the manifest's dataset version and a named corpus snapshot")
    expected = reference["expected_outputs"]
    if not isinstance(expected, dict) or expected.keys() != {task["task_id"] for task in snapshot["tasks"]}:
        raise ValueError("RAG reference must define a rubric for every task")
    for task_id, rubric in expected.items():
        fields = {"expected", "answer_points", "allowed_doc_ids"}
        if version == GROUPED_SCORER_VERSION:
            fields.add("required_doc_groups")
        if not isinstance(rubric, dict) or rubric.keys() != fields:
            raise ValueError(f"invalid RAG rubric for {task_id!r}")
        points, doc_ids = rubric["answer_points"], rubric["allowed_doc_ids"]
        if not isinstance(points, list) or not all(_nonempty(point) for point in points) or not _doc_ids(doc_ids):
            raise ValueError(f"invalid answer points or document IDs for {task_id!r}")
        if version == GROUPED_SCORER_VERSION:
            groups = rubric["required_doc_groups"]
            if (not isinstance(groups, list) or any(not _doc_ids(group) or not group for group in groups)
                    or {identifier for group in groups for identifier in group} != set(doc_ids)):
                raise ValueError(f"required document groups must cover precisely the allowed documents for {task_id!r}")
        if rubric["expected"] == "answer" and points and doc_ids:
            continue
        if rubric["expected"] == "abstain" and not points and not doc_ids:
            continue
        raise ValueError(f"{task_id!r}: answer requires answer points and documents; abstain requires neither")


def review_template(status, reference):
    reviews = {}
    for job in status["jobs"]:
        if job["execution"] != "COMPLETED" or job["evaluation"] == "COMPLETED":
            continue
        task_id = job["task_id"]
        rubric = reference["expected_outputs"][task_id]
        reviews[task_id] = {
            "attempt_id": job["attempt_id"],
            "result_sha256": json_sha256(job["result"]),
            "answer_points_met": [None] * len(rubric["answer_points"]),
            "citations_supported": None,
            "supporting_doc_ids": [],
            "abstained": None,
        }
    return {
        "experiment_id": status["experiment_id"],
        "reference_sha256": json_sha256(reference),
        "reviewer": "",
        "reviews": reviews,
    }


def validate_reviews(document, experiment_id, reference):
    if (not isinstance(document, dict)
            or document.keys() != {"experiment_id", "reference_sha256", "reviewer", "reviews"}
            or document["experiment_id"] != str(experiment_id) or not _nonempty(document["reviewer"])
            or not isinstance(document["reviews"], dict) or not document["reviews"]):
        raise ValueError("RAG review requires the experiment ID, a reviewer and at least one task review")
    if document["reference_sha256"] != json_sha256(reference):
        raise ValueError("RAG review uses a different scoring reference")
    expected = reference["expected_outputs"]
    for task_id, review in document["reviews"].items():
        if task_id not in expected:
            raise ValueError(f"unknown reviewed task {task_id!r}")
        if (not isinstance(review, dict) or review.keys() != {
                "attempt_id", "result_sha256", "answer_points_met", "citations_supported",
                "supporting_doc_ids", "abstained",
            }):
            raise ValueError(f"invalid RAG review fields for {task_id!r}")
        if (not _nonempty(review["attempt_id"]) or not _nonempty(review["result_sha256"])
                or type(review["abstained"]) is not bool or not _doc_ids(review["supporting_doc_ids"])):
            raise ValueError(f"invalid evidence or abstention decision for {task_id!r}")
        flags = review["answer_points_met"]
        if (not isinstance(flags, list) or len(flags) != len(expected[task_id]["answer_points"])
                or any(type(flag) is not bool for flag in flags)):
            raise ValueError(f"{task_id!r}: record one boolean per answer point")
        if expected[task_id]["expected"] == "answer":
            if type(review["citations_supported"]) is not bool:
                raise ValueError(f"{task_id!r}: record whether the citations support the answer")
        elif review["citations_supported"] is not None or review["supporting_doc_ids"]:
            raise ValueError(f"{task_id!r}: citation checks do not apply to abstention-only tasks")


def evaluate_rag(result, rubric, review, reviewer, corpus_version):
    output = result.get("output")
    if (not isinstance(output, dict) or not isinstance(output.get("answer"), str)
            or ("required_doc_groups" in rubric and not _nonempty(output["answer"]))):
        return {"evaluation": "ERROR", "quality": None, "error_code": "OUTPUT_MISSING"}
    source_ids = output.get("source_ids")
    if not _doc_ids(source_ids):
        return {"evaluation": "ERROR", "quality": None, "error_code": "SOURCE_IDS_INVALID"}

    expects_abstention = rubric["expected"] == "abstain"
    supporting_ids = set(review["supporting_doc_ids"])
    criteria = {
        "answer_points": None if expects_abstention else all(review["answer_points_met"]),
        "source_support": None if expects_abstention else (
            review["citations_supported"] and bool(supporting_ids)
            and supporting_ids <= set(source_ids) and supporting_ids <= set(rubric["allowed_doc_ids"])
            and all(supporting_ids.intersection(group) for group in rubric.get("required_doc_groups", ()))
        ),
        "abstention": review["abstained"] == expects_abstention,
    }
    return {
        "evaluation": "COMPLETED",
        "quality": "PASS" if all(value for value in criteria.values() if value is not None) else "FAIL",
        "error_code": None,
        "review": {
            "reviewer": reviewer,
            "corpus_version": corpus_version,
            "criteria": criteria,
            "answer_points_met": review["answer_points_met"],
            "citations_supported": review["citations_supported"],
            "abstained": review["abstained"],
            "supporting_doc_ids": review["supporting_doc_ids"],
            "review_sha256": json_sha256({"reviewer": reviewer, "review": review}),
        },
    }
