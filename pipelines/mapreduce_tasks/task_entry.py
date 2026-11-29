"""Explicit task names keep the Hadoop job commands easy to inspect."""
import argparse
import parse_records
import q1
import q2
import q3

TASKS = {
    "q1-map": q1.mapper, "q1-reduce": q1.reducer,
    "q2-host-map": q2.host_mapper, "q2-host-reduce": q2.host_reducer,
    "q2-resource-map": q2.resource_mapper, "q2-resource-reduce": q2.resource_reducer,
    "q3-host-map": q3.host_mapper, "q3-host-reduce": q3.host_reducer,
    "q3-hour-map": q3.hour_mapper, "q3-hour-reduce": q3.hour_reducer,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task", choices=["parse", *TASKS])
    parser.add_argument("--batch-id", type=int)
    args = parser.parse_args()
    if args.task == "parse":
        if args.batch_id is None or args.batch_id < 1:
            parser.error("parse requires a positive --batch-id")
        parse_records.run(args.batch_id)
    else:
        TASKS[args.task]()


if __name__ == "__main__":
    main()
