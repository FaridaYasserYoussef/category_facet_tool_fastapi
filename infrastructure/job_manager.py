import asyncio
class JobManager:
    _instance = None
    def __init__(self):
        self.keys_cleaning_jobs = {}
        self.lock = asyncio.Lock()

    
    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    

    async def create_job(self, job_id):

        async with self.lock:
            if job_id not in self.keys_cleaning_jobs:
                loop = asyncio.get_running_loop()
                future = loop.create_future()

                self.keys_cleaning_jobs[job_id] = future
                print("created job and added it in the jobs dict")
                return future, True
            else:
                print("attempted to create job but found it in the jobs dict")
                return self.keys_cleaning_jobs[job_id], False
    


    async def finish(self, job_id, result):
        async with self.lock:
            future = self.keys_cleaning_jobs.get(job_id)

            if future and not future.done():
                future.set_result(result)
                print("sent specs_new to the requests awaiting for it")

            self.keys_cleaning_jobs.pop(job_id, None)
            print("removed job from jobs dict")

    
    async def fail(self, job_id, error):

        async with self.lock:
            future = self.keys_cleaning_jobs.get(job_id)

            if future and not future.done():
                future.set_exception(error)

            self.keys_cleaning_jobs.pop(job_id, None)


