"""Fair isolated Kafka consume-transform-produce comparison, with actual child exit.
One input partition and identical 2000 messages, batches of 100; only commit order differs.
"""
import argparse
import csv
import json
import os
import subprocess
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

MODES=("at-most-once","at-least-once","exactly-once")
BATCH=100


def dumps(x):
    return json.dumps(x,separators=(",",":")).encode()


def worker():
    from confluent_kafka import Consumer, Producer, TopicPartition
    _,_,bootstrap,topic,out,group,mode,case,n,inject,stats_file=sys.argv
    n=int(n); inject=inject=="yes"
    conf={"bootstrap.servers":bootstrap,"client.id":f"delivery-shmahailo-{mode}","acks":"all","enable.idempotence":True}
    if mode=="exactly-once":
        conf["transactional.id"]=group
        conf["transaction.timeout.ms"]=60000
    producer=Producer(conf)
    if mode=="exactly-once":
        # Reusing ID fences the dead instance and aborts its unfinished transaction.
        producer.init_transactions(60)
    c=Consumer({"bootstrap.servers":bootstrap,"group.id":group,
                "client.id":"bench-consumer-shmahailo","auto.offset.reset":"earliest",
                "enable.auto.commit":False,"enable.auto.offset.store":False,"isolation.level":"read_committed",
                "session.timeout.ms":6000,"heartbeat.interval.ms":2000,"max.poll.interval.ms":300000})
    c.subscribe([topic])
    num=batches=0
    start=None
    errors=[]
    def ack(err,msg):
        if err is not None:
            errors.append(str(err))
    def fail():
        print(f"INJECTED PROCESS EXIT 73: {mode}",flush=True)
        os._exit(73)
    try:
        # Topic contains only n immutable records, offset 0..n-1.
        until=time.monotonic()+120
        while True:
            messages=c.consume(BATCH,timeout=2)
            if not messages:
                if time.monotonic()>until:
                    raise TimeoutError("benchmark input not received")
                # If previous start finished, last offset was n. Worker always ends at n.
                continue
            if any(m.error() is not None for m in messages):
                raise RuntimeError([str(m.error()) for m in messages if m.error()])
            if start is None:
                start=time.perf_counter()
            offsets=[TopicPartition(topic,0,messages[-1].offset()+1)]
            if mode=="at-most-once":
                c.commit(offsets=offsets,asynchronous=False)
                if inject: fail()    # loss: offsets advanced, no output
            if mode=="exactly-once":
                producer.begin_transaction()
            for m in messages:
                seq=json.loads(m.value())["seq"]
                producer.produce(out,key=f"{case}|{seq}".encode(),value=dumps({"case":case,"seq":seq}),
                                 partition=0,on_delivery=ack)
                producer.poll(0)
            if producer.flush(30) or errors:
                raise RuntimeError(f"Delivery failure: {errors}")
            if inject: fail()  # at-least -> duplicates; EOS -> uncommitted output
            if mode=="exactly-once":
                producer.send_offsets_to_transaction(offsets,c.consumer_group_metadata(),30)
                producer.commit_transaction(30)
            elif mode=="at-least-once":
                c.commit(offsets=offsets,asynchronous=False)
            num+=len(messages);batches+=1
            if offsets[0].offset>=n:
                break
        elapsed=time.perf_counter()-start
        result={"processed":num,"batches":batches,"processing_s":elapsed,
                "processing_per_s":num/elapsed}
        Path(stats_file).write_text(json.dumps(result),encoding="utf-8")
        print(f"{mode}/{case}: processed {num} records in {elapsed:.3f}s",flush=True)
    finally:
        c.close()


def read_output(bootstrap,out,case,n,isolation):
    """Read from beginning until partition EOF. Transaction control records are not returned."""
    from confluent_kafka import Consumer, TopicPartition, KafkaError
    consumer=Consumer({"bootstrap.servers":bootstrap,"group.id":"verify-bench-"+uuid.uuid4().hex,
                       "enable.auto.commit":False,"enable.partition.eof":True,
                       "isolation.level":isolation})
    consumer.assign([TopicPartition(out,0,0)])
    counted=Counter()
    try:
        until=time.monotonic()+60
        while time.monotonic()<until:
            msg=consumer.poll(1)
            if msg is None: continue
            if msg.error():
                if msg.error().code()==KafkaError._PARTITION_EOF:
                    break
                raise RuntimeError(msg.error())
            payload=json.loads(msg.value())
            if payload["case"]==case:
                counted[payload["seq"]]+=1
        else: raise TimeoutError("Output verification failed to reach EOF")
    finally:
        consumer.close()
    if any(not isinstance(s,int) or not 0<=s<n for s in counted):
        raise AssertionError("Unexpected event ID")
    return sum(counted.values()),len(counted),n-len(counted),sum(c-1 for c in counted.values())


def main():
    if len(sys.argv)>1 and sys.argv[1]=="--worker":
        worker()
        return
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    ap=argparse.ArgumentParser()
    ap.add_argument("--bootstrap",default="kafka:29092")
    ap.add_argument("--count",type=int,default=2000)
    args=ap.parse_args()
    if args.count<BATCH*2 or args.count%BATCH:
        ap.error("count must be a multiple of 100, at least 200")
    run=uuid.uuid4().hex[:12]
    topic=f"solar-bench-input-shmahailo-{run}"
    out=f"solar-bench-output-shmahailo-{run}"
    admin=AdminClient({"bootstrap.servers":args.bootstrap})
    futures=admin.create_topics([NewTopic(topic,1,1),NewTopic(out,1,1)])
    for name,f in futures.items():
        f.result(30)
        print("Created",name,flush=True)
    producer=Producer({"bootstrap.servers":args.bootstrap,"enable.idempotence":True,"acks":"all"})
    errors=[]
    def ack(err,msg):
        if err: errors.append(str(err))
    for seq in range(args.count):
        producer.produce(topic,key=str(seq).encode(),value=dumps({"seq":seq}),partition=0,on_delivery=ack)
        producer.poll(0)
    if producer.flush(30) or errors:
        raise RuntimeError(f"Input not acknowledged {errors}")
    results=Path("results")
    rows=[]
    for mode in MODES:
        for scenario in ("clean","fault"):
            case=mode+"-"+scenario
            group=f"solar-bench-shmahailo-{run}-{case}"
            stats=results/f"bench_{case}_worker.json"
            if stats.exists(): stats.unlink()
            cmd=[sys.executable,__file__,"--worker",args.bootstrap,topic,out,group,mode,case,str(args.count)]
            started=time.perf_counter()
            if scenario=="fault":
                killed=subprocess.run(cmd+["yes",str(stats)],timeout=180,check=False)
                if killed.returncode!=73:
                    raise AssertionError(f"Fault injection failed, exit={killed.returncode}")
            subprocess.run(cmd+["no",str(stats)],timeout=180,check=True)
            wall=time.perf_counter()-started
            measurement=json.loads(stats.read_text(encoding="utf-8"))
            count,unique,lost,duplicates=read_output(args.bootstrap,out,case,args.count,"read_committed")
            raw_count,_,_,_=read_output(args.bootstrap,out,case,args.count,"read_uncommitted")
            # Kafka consume() may return a partial first batch. Use actual difference, not assume loss=100.
            if scenario=="clean":
                assert (lost,duplicates,count)==(0,0,args.count),case
            elif mode=="at-most-once":
                assert 0<lost<=BATCH and duplicates==0,case
            elif mode=="at-least-once":
                assert lost==0 and 0<duplicates<=BATCH,case
            else:
                assert lost==duplicates==0 and count==args.count and raw_count>count,case
            row={"run_id":run,"mode":mode,"scenario":scenario,"sent":args.count,"committed_output":count,
                 "unique_output":unique,"lost":lost,"duplicates":duplicates,"read_uncommitted_output":raw_count,
                 "wall_elapsed_s":wall,"worker_processed":measurement["processed"],"worker_batches":measurement["batches"],
                 "worker_processing_s":measurement["processing_s"],"worker_processing_per_s":measurement["processing_per_s"],
                 "result":"PASS"}
            rows.append(row)
            print(f"{case}: committed={count} unique={unique} lost={lost} duplicates={duplicates} raw={raw_count}",flush=True)
    with (results/"delivery_benchmark.csv").open("w",newline="",encoding="utf-8") as file:
        writer=csv.DictWriter(file,fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    (results/"delivery_benchmark.json").write_text(json.dumps({"input_topic":topic,"output_topic":out,
                  "input_records":args.count,"batch_size":BATCH,"runs":rows},indent=2),encoding="utf-8")
    print("SUCCESS: verified clean and injected-failure deliveries for all three guarantees.")


if __name__=="__main__":
    main()
