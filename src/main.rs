use std::collections::VecDeque;
use std::time::Instant;

struct Job {
    name: String,
    work: Box<dyn FnOnce() + Send>,
}

struct Runtime {
    queue: VecDeque<Job>,
}

impl Runtime {
    fn new() -> Self {
        Runtime {
            queue: VecDeque::new(),
        }
    }
    fn submit(&mut self, job: Job) {
        self.queue.push_back(job);
    }
    fn run_all(&mut self) {
        let mut handles = Vec::new();
        while let Some(job) = self.queue.pop_front() {
            let handle = std::thread::spawn(move || {
            let start = Instant::now();
            (job.work)();
            let elapsed = start.elapsed();
            println!("job {} took {:?}", job.name, elapsed);
        
    });
    handles.push(handle);
}
for handle in handles {
    handle.join().unwrap();
}
    }
}

fn main() {
    let mut rt = Runtime::new();
    let job = Job {
        name: String::from("say hello"),
        work: Box::new(|| {
            println!("hello from inside the job");
            std::thread::sleep(std::time::Duration::from_secs(1));

        }),
        
    };
    rt.submit(job);
    let job = Job {
        name: String::from("say job"),
        work: Box::new(|| {
            println!("job");
            std::thread::sleep(std::time::Duration::from_secs(1));

        }),
    };
    rt.submit(job);
    let job = Job {
        name: String::from("say this is the third job"),
        work: Box::new(|| {
            println!("this is the third job");
            std::thread::sleep(std::time::Duration::from_secs(1));

        }),
    };
    rt.submit(job);
    
    let total = Instant::now();
    rt.run_all();
    println!("total: {:?}", total.elapsed());
}
