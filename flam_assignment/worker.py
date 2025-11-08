import time
import subprocess
from job_manager import JobManager, now_iso

class Worker:
    def __init__(self, worker_id):
        self.worker_id = worker_id
        self.manager = JobManager()

    def run(self):
        print(f"[Worker-{self.worker_id}] Started")

        while self.manager.get_control("workers_should_stop") == "0":
            job = self.manager.fetch_and_lock_pending()

            if not job:
                time.sleep(1)
                continue

            job_id = job["id"]
            command = job["command"]
            attempts = job["attempts"]
            max_retries = job["max_retries"]

            print(f"[Worker-{self.worker_id}] Running job {job_id}: {command}")

            try:
                result = subprocess.run(command, shell=True, capture_output=True, text=True)
                if result.returncode == 0:
                    conn = self.manager._connect()
                    cur = conn.cursor()
                    cur.execute("""
                        UPDATE jobs
                        SET state='completed',
                            result=?,
                            updated_at=?
                        WHERE id=?
                    """, (result.stdout.strip(), now_iso(), job_id))
                    conn.commit()
                    conn.close()
                    print(f"✅ Job {job_id} completed with result: {result.stdout.strip()}")


            except Exception as e:
                attempts += 1
                if attempts > max_retries:
                    self.manager.move_to_dead(job_id, str(e))
                    print(f"❌ Job {job_id} failed permanently -> DLQ")
                else:
                    backoff = 2 ** attempts
                    print(f"⚠️ Job {job_id} failed. Retrying in {backoff}s")
                    time.sleep(backoff)
                    self.manager.update_job_state(job_id, "pending", attempts, str(e))

        print(f"[Worker-{self.worker_id}] Stopped")


if __name__ == "__main__":
    worker = Worker("1")
    worker.run()
