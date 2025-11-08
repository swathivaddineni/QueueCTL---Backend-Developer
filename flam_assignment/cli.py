import argparse
from job_manager import JobManager

manager = JobManager()

def submit_job(task):
    job_id = manager.enqueue({"command": task})
    print(f"✅ Job submitted! Job ID: {job_id}")

def job_status(job_id):
    status = manager.get_job_status(job_id)
    print(f"📍 Job {job_id} Status: {status}")

def job_logs(job_id):
    logs = manager.get_job_logs(job_id)
    print(f"🧾 Logs for {job_id}:")
    print(logs if logs else "No logs found.")

def job_result(job_id):
    result = manager.get_job_result(job_id)
    if result:
        print(f"🟢 Result for {job_id}:\n{result}")
    else:
        print(f"⚠️ No result found for Job ID: {job_id}")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["submit", "status", "logs", "result", "stop-workers"])
    parser.add_argument("value", help="Value for the command")
    args = parser.parse_args()


    if args.command == "submit":
        submit_job(args.value)
    elif args.command == "status":
        job_status(args.value)
    elif args.command == "logs":
        job_logs(args.value)
    elif args.command == "result":
        job_result(args.value)
    elif args.command == "result":
        job_id = args.value
        from job_manager import JobManager
        jm = JobManager()
        result = jm.get_job_result(job_id)
        if result:
           print(f"📄 Result for Job {job_id}:\n{result}")
        else:
           print(f"⚠️ No result found for Job {job_id}. It may still be processing or failed.")
    elif args.command == "stop-workers":
        from job_manager import JobManager
        jm = JobManager()
        jm.set_control("workers_should_stop", "1")
        print("🛑 All workers have been instructed to stop gracefully.")





if __name__ == "__main__":
    main()
