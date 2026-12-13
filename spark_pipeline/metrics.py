"""Read stage metrics for one job group from the Spark UI's REST API.

The same numbers the Spark UI shows on its Stages tab: input bytes read, shuffle
bytes written and read, and executor run time. Used by the benchmark to say
where the time goes instead of only how long it took.
"""
import json
import urllib.request


def _get(url: str):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))   # the UI is local: never proxy
    with opener.open(url, timeout=10) as r:
        return json.loads(r.read())


def job_group_metrics(spark, group: str) -> dict:
    sc = spark.sparkContext
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    jobs = [j for j in _get(f"{base}/jobs") if j.get("jobGroup") == group]
    stage_ids = {s for j in jobs for s in j["stageIds"]}
    out = {"jobs": len(jobs), "stages": 0, "tasks": 0, "input_bytes": 0, "shuffle_write_bytes": 0,
           "shuffle_read_bytes": 0, "executor_run_ms": 0}
    for sid in stage_ids:
        for att in _get(f"{base}/stages/{sid}"):
            if att.get("status") != "COMPLETE":
                continue
            out["stages"] += 1
            out["tasks"] += att.get("numCompleteTasks", 0)
            out["input_bytes"] += att.get("inputBytes", 0)
            out["shuffle_write_bytes"] += att.get("shuffleWriteBytes", 0)
            out["shuffle_read_bytes"] += att.get("shuffleReadBytes", 0)
            out["executor_run_ms"] += att.get("executorRunTime", 0)
    return out
