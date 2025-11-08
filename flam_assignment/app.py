import queue
import threading
import time

class JobManager:
    def __init__(self):
        self.job_queue = queue.Queue()
        self.control_flag = False

    def add_job(self, job):
        self.job_queue.put(job)
        print(f"[JOB ADDED] {job}")

    def get_job(self):
        try:
            return self.job_queue.get(timeout=1)
        except:
            return None

    def stop_workers(self):
        self.control_flag = True

class Worker(threading.Thread):
    def __init__(self, manager, worker_id):
        super().__init__(daemon=True)
        self.manager = manager
        self.worker_id = worker_id

    def run(self):
        while not self.manager.control_flag:
            job = self.manager.get_job()
            if job:
                print(f"[WORKER {self.worker_id}] Processing: {job}")
                time.sleep(2)  # simulate work
                print(f"[WORKER {self.worker_id}] Finished: {job}")
            else:
                time.sleep(1)

def start_workers(count, manager):
    workers = []
    for i in range(count):
        w = Worker(manager, worker_id=i+1)
        w.start()
        workers.append(w)
    return workers

if __name__ == "__main__":
    manager = JobManager()

    # Start 3 workers
    workers = start_workers(3, manager)

    # Add jobs
    for i in range(5):
        manager.add_job(f"Task {i+1}")
        time.sleep(0.5)

    time.sleep(10)
    manager.stop_workers()

    print("✅ All jobs done & workers stopped.")
