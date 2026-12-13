import json
from contextlib import closing

import pyarrow.parquet as pq

from common.connections import redis_client
from streaming.store import DATA,connect


def main():
    files=sorted((DATA/"bronze").glob("batch-*/*.parquet"))
    labels=list((DATA/"feedback/labels.parquet").glob("*.parquet"))
    cache=redis_client()
    with closing(connect()) as db:
        hot=next(cache.scan_iter("fs:features:*"))
        latest=cache.hgetall(hot)
        uid=latest[b"txn_id"].decode()
        feature_source=db.execute("SELECT features FROM decisions WHERE id=?",(uid,)).fetchone()
        assert json.loads(latest[b"values"])==json.loads(feature_source[0])
        last=next(iter(db.execute("SELECT payload FROM decisions ORDER BY scored DESC LIMIT 1")))[0]
        review=pq.read_table(labels[0]).to_pylist()[0]
        assert db.execute("SELECT 1 FROM decisions WHERE id=?",(review["txn_id"],)).fetchone()
        print(json.dumps({"bronze_files":len(files),"bronze_rows":sum(pq.ParquetFile(f).metadata.num_rows for f in files),
              "schema":str(pq.read_schema(files[-1])),"hot_store_sample":{"key":hot.decode(),"txn_id":uid,"features":json.loads(latest[b"values"])},
              "total_decisions":db.execute("SELECT COUNT(*) FROM decisions").fetchone()[0],"latest_decision":json.loads(last),
              "feedback_files":len(labels),"verified_feedback":review["feedback_id"],"pass":True},indent=2))


if __name__=="__main__":
    main()
