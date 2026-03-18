#if 1
#include "threadpool.h"
#include <functional>
#include <thread>
#include <iostream>
#include <chrono>
/*
std::vector<Thread*> threads_;   //线程队列
size_t initThreadSize_;       //初始的线程数量
size_t threadSizeThreshold_;  //线程数量上限阈值
std::queue<std::shared_ptr<Task>> taskQue_;   //任务队列
std::atomic_uint taskSize_;   //当前任务队列中的任务数量  需要保证线程安全  采用原子类型即可   不需要互斥锁【互斥锁太“重”】
size_t taskQueMaxThreshold_;    //任务数量上限阈值
std::mutex taskQueMtx_;  //保证任务队列的线程安全
std::condition_variable notFull_;    //表示任务队列不满
std::condition_variable notEmpty_;   //表示任务队列不空
PoolMode poolMode_;  //当前线程池的工作模式
*/
const int TASK_MAX_THRESHOLD = INT32_MAX;   //任务队列中的最大任务数量 2³¹ - 1  
const int THREAD_MAX_THRESHOLD = 8;   //最大线程数量
const int THREAD_MAX_IDLE_TIME = 10;  //线程最大空闲时间 60s
//线程池构造
threadPool::threadPool()
	: initThreadSize_(0)
	, taskSize_(0)
	, idleThreadSize_(0)
	, curThreadSize_(0)
	, taskQueMaxThreshold_(TASK_MAX_THRESHOLD)     //代码编写原则  涉及到这种数字 不要直接写数字  出现数字的地方要用有意义的名字来代替
	, threadSizeThreshold_(THREAD_MAX_THRESHOLD)
	, poolMode_(PoolMode::MODE_FIXED)   //线程池工作模式默认为FIXED 即线程数量固定
	, isPoolRunning_(false)
{ }

//线程池析构  
threadPool::~threadPool()
{ 
	isPoolRunning_ = false;

	//等待线程池里的所有线程结束  线程有两种状态：1.等待状态  2.正在执行任务
	std::unique_lock<std::mutex> lock(taskQueMtx_);

	notEmpty_.notify_all();   //唤醒所有正在等待的线程

	exitCond_.wait(lock, [&]()->bool { return threads_.size() == 0; });
}
//设置当前线程池的工作模式
void threadPool::setMode(PoolMode mode)
{
	//用户启动线程池以后不可以再去设置工作模式
	if (checkRunningState())
		return;

	poolMode_ = mode;
}



//设置task任务队列上限阈值
void threadPool::setTaskQueMaxThreshold(size_t threshold)
{
	//用户启动线程池以后不可以再去设置任务队列上限
	if (checkRunningState())
		return;

	taskQueMaxThreshold_ = threshold;
}

//给线程池提交任务 【核心！！！】  用户调用该函数接口，传入任务对象，生产任务   【生产者】
Result threadPool::submitTask(std::shared_ptr<Task> sp)
{
	//获取锁
	std::unique_lock<std::mutex> lock(taskQueMtx_);
	
	//线程的通信   等待任务队列有空余   【即当任务队列满时，等待任务队列中的任务被消费再去提交新的任务】
	//用户提交任务  最长不能阻塞超过1秒 否则判断提交任务失败  返回
	//三种常用函数  【wait()一直等】   【wait_for()等一定的时间，比如 1s 5s】  【wait_until()等到某个时间点】
	if (!notFull_.wait_for(lock, std::chrono::seconds(1),
		[&]()->bool { return taskSize_ < taskQueMaxThreshold_; }))
	{
		//表示等待1秒之后  条件还没有满足  说明任务队列已满
		std::cout << "task queue is full, submit task fail." << std::endl;
		//某些场景下，用户需要 任务执行完之后的返回值  所以不能只考虑 返回值为void类型 的情况
		//设计Result返回值  有两种方式  一是将result包含在Task类中(将getResult()作为Task类的成员函数) return task->getResult()
		//                            二是直接由Result类返回  return Result(task)
		//但是第一种方法是不行的  因为用户想要任务返回值的时刻不确定  有可能任务执行完很久才调用其返回值 如果使用第一种方法，task对象已经析构了，不存在了，再去调用getResult()函数肯定不能得到预期结果
		return Result(sp, false);
	}
	
	//将当前线程挂起，进入等待状态，同时释放lock
	//notFull_.wait(lock, [&]()->bool{ return taskSize_ < taskQueMaxThreshold_; }); //相当于  while(taskSize_ == taskQueMaxThreshold_)
																							//{
																							////将当前线程挂起，进入等待状态，同时释放lock
																							//	notFull_.wait(lock);
																							//}
	

	//任务队列有空余 直接将新任务放入任务队列中
	taskQue_.emplace(sp);
	taskSize_++;

	//新任务放入任务队列后，任务队列肯定不空了  在notEmpty_上通知消费者 分配线程执行任务
	notEmpty_.notify_all();

	//添加cached模式  该模式适合 任务处理比较紧急，使用场景：小而快的任务
	//需要根据【任务数量和空闲线程数量】来决定是否创建新的线程
	if (poolMode_ == PoolMode::MODE_CACHED
		&& taskSize_ > idleThreadSize_
		&& curThreadSize_ < threadSizeThreshold_)
	{
		std::cout << ">>> create new thread..." << std::endl;
		//创建新的线程  std::unique_ptr<Thread>
		auto ptr = std::make_unique<Thread>(std::bind(&threadPool::threadFunc, this,std::placeholders::_1));
		int threadId = ptr->getId();
		threads_.emplace(threadId, std::move(ptr));

		//启动新添加的线程呢
		threads_[threadId]->start();

		//关于线程数量的所有变量需要更新
		curThreadSize_++;
		idleThreadSize_++;
	}

	//返回任务的Result对象 
	return Result(sp);
}

//设置线程数量上限阈值
void threadPool::setThreadMaxSizeThreshold(size_t threshold)
{
	if (checkRunningState())
		return;
	threadSizeThreshold_ = threshold;
}

//开启线程池
void threadPool::start(size_t initThreadSize)   //用户可以设置初始线程数量  没有设置就为默认值4[声明处]  原先的setInitThreadSize函数就不要了
{
	//设置线程池的启动状态
	isPoolRunning_ = true;
	
	//记录线程初始数量
	initThreadSize_ = initThreadSize;

	//线程池里的线程数量
	curThreadSize_ = initThreadSize;

	//创建线程对象
	for (int i = 0; i < initThreadSize; i++)
	{
		//创建 thread线程的时候  将线程函数通过bind绑定到 Thread线程对象
		//std::unique_ptr<Thread> ptr = std::make_unique<Thread>(std::bind(&threadPool::threadFunc, this));
		auto ptr = std::make_unique<Thread>(std::bind(&threadPool::threadFunc, this, std::placeholders::_1));
																										//【该句代码 threads_.emplace_back(new Thread(std::bind(&threadPool::threadFunc, this))); 没有使用智能指针前 使用new 需要手动delete 容易造成内存泄露】
		int threadId = ptr->getId();
		threads_.emplace(threadId,std::move(ptr));    // 不要忘记使用 move 函数 将左值转换为 右值   emplace_back函数接受右值，不接受左值       
		
	}

	//启动线程
	for (int i = 0; i < initThreadSize; i++)
	{
		threads_[i]->start();
		idleThreadSize_++;   //记录初始的空闲线程数量
	}

}

#if 0
//线程池创建线程之后  
// 接着启动线程 【其中每一个线程都需要运行一个线程函数threadFunc，这里的线程函数是要线程池threadPool来提供的】
// (如果线程函数写在Thread类里面的话，线程函数调用线程池类里的成员变量就很麻烦，所以直接由线程池类提供线程函数)
//定义线程函数   线程池的所有线程从任务队列里面消费任务    【消费者】
void threadPool::threadFunc(int threadId)
{
	//std::cout << "begin threadFunc tid:" << std::this_thread::get_id() << std::endl;
	//std::cout << "end threadFunc tid:" << std::this_thread::get_id() << std::endl;
	
	//记录执行任务时刻
	auto lastTime = std::chrono::high_resolution_clock().now();

	//线程函数应该一直从任务队列里取任务 执行任务
	for (;;) 
	{
		std::shared_ptr<Task> task;
		{
			//1.获取锁
			std::unique_lock<std::mutex> lock(taskQueMtx_);

			std::cout << std::this_thread::get_id() << "尝试获取任务..." << std::endl;

			//cached模式下  有可能已经创建了很多线程，但是空闲时间超过了60秒
			//应该将多余的线程结束回收掉 【超过initThreadSize_数量的线程要进行回收】
			//当前时间 - 上一次执行任务的时间 > 60s
			if (poolMode_ == PoolMode::MODE_CACHED) 
			{
				//每一秒返回一次   怎么区分 超时返回  还是有任务待执行返回
				while (taskSize_ == 0) 
				{
					//notEmpty_.wait_for(lock, std::chrono::seconds(1));  //notEmpty_等待一秒钟就会返回 返回值类型为cv_status 超时返回timeout
					//条件变量超时返回
					if (std::cv_status::timeout == notEmpty_.wait_for(lock, std::chrono::seconds(1))) 
					{
						auto now = std::chrono::high_resolution_clock().now();
						auto dur = std::chrono::duration_cast<std::chrono::seconds>(now - lastTime);
						if (dur.count() >= THREAD_MAX_IDLE_TIME       //空闲时间超过60秒
							&& curThreadSize_ > initThreadSize_)      //超过initThreadSize_数量的线程需要回收
						{
							//回收当前线程 即进行如下操作：
							//把线程对象从线程池里删除【怎么删除？采用unordered_map  Thread类添加线程ID变量 =》make_pair线程ID变量和线程对象 不要直接使用vector容器】
							//与线程数量相关的变量要进行修改
							threads_.erase(threadId);    //threads_通过threadId删除线程对象
							curThreadSize_--;
							idleThreadSize_--;

							std::cout << "this thread  " << std::this_thread::get_id() << "  exit..." << std::endl;
							return;
						}
					}
				}

			}
			else 
			{
				//2.等待notEmpty_条件  【只有任务队列不为空 才能从任务队列里面获取任务】
				notEmpty_.wait(lock, [&]()->bool { return taskQue_.size() > 0; });//条件满足时，不会阻塞，而是继续执行后续代码
			}

			idleThreadSize_--;

			std::cout << std::this_thread::get_id() << "获取任务成功..." << std::endl;
			
			//从任务队列里面取一个任务出来
			task = taskQue_.front();  //等价于 std::shared_ptr<Task> task = taskQue_.front();
			taskQue_.pop();
			taskSize_--;
			
			//取完一个任务以后 发现还有多余的任务 就通知其他线程来获取任务
			if (taskQue_.size() > 0) 
			{
				notEmpty_.notify_all();
			}

			//3.在notFull_上进行通知 
			//取出一个任务之后，任务队列肯定是不满的，在notFull_进行通知，可以往任务队列添加新任务了
			notFull_.notify_all();

		}//在这里就应该把锁释放掉【所以加了一个作用域】  
		//如果不在这里把锁释放掉 相当于这个线程要把任务执行完毕之后才把锁释放【任务没执行完，其他的线程拿不到锁，会出现一直只有一个线程工作的情况】
		//也就是说这个锁保证线程取到任务即可 不用等任务执行完毕

		//4.当前线程负责执行这个任务   【任务执行 run】
		if (task != nullptr) 
		{
			//task->run();  

			//这里任务执行函数 应该满足一下两点要求 即
			//1.执行任务； 2.执行完任务之后的返回值应通过setVal方法给到Result   
			//但是现在Task中的run()函数为纯虚函数 没有办法直接提供实现 
			//所以需要将run()函数封装一下 
			task->exec();    //用户不用提供该方法的实现，依旧只需要提供run()函数的实现
		}

		//任务处理完了 空余的线程++
		idleThreadSize_++;

		//更新线程执行完任务的时刻
		lastTime = std::chrono::high_resolution_clock().now();
	}


}
#endif
//
bool threadPool::checkRunningState() const
{
	return isPoolRunning_;
}



//////////////---- 线程方法实现 ----//////////////
//线程构造
Thread::Thread(ThreadFunc func)
	: func_(func)
	, threadId_(generateId_++)
{ }

//线程析构
Thread::~Thread()
{ }

//启动线程
void Thread::start()
{
	//创建一个线程来执行一个线程函数
	std::thread t(func_, threadId_);
	//分离线程    【如果不分离线程  当出作用域时，临时对象t会析构，导致func_终止】
	t.detach();
}

//类内静态变量 在类外 进行初始化
int Thread::generateId_ = 0;

//获取线程ID
int Thread::getId() const
{
	return threadId_;
}

//////////////////----  Task方法实现  ----//////////////////
Task::Task()
	: result_(nullptr)
{ }

void Task::exec()
{
	if (result_ != nullptr)
		result_->setVal(run());  //这里发生多态调用
}

void Task::setResult(Result* res)
{
	result_ = res;
}

//----  Result类方法实现  ----//
Result::Result(std::shared_ptr<Task> task, bool isValid) 
	: task_(task)
	, isValid_(isValid)
{ 
	task_->setResult(this);   //将当前的Result对象给到Task中的result_
}


//获取任务执行完的返回值         【谁调用的？？  Task::exec()调用】
void Result::setVal(Any any)
{
	// 先存储task的返回值
	//this->any_ = std::move(any);
	any_ = std::move(any);

	//获取task返回值后 增加信号量资源
	sem_.post();
}

//用户调用该方法 获取任务的返回值    【用户调用的】
Any Result::get()
{
	if (!isValid_)
		return "";

	sem_.wait();  //task如果没有执行完  这里会阻塞用户的线程  等待任务执行完
	return std::move(any_);
}

#endif


#if 1
/*
--------------------------【没有考虑线程析构】---------------------------
//线程池创建线程之后
// 接着启动线程 【其中每一个线程都需要运行一个线程函数threadFunc，这里的线程函数是要线程池threadPool来提供的】
// (如果线程函数写在Thread类里面的话，线程函数调用线程池类里的成员变量就很麻烦，所以直接由线程池类提供线程函数)
//定义线程函数   线程池的所有线程从任务队列里面消费任务    【消费者】
void threadPool::threadFunc(int threadId)
{
	//std::cout << "begin threadFunc tid:" << std::this_thread::get_id() << std::endl;
	//std::cout << "end threadFunc tid:" << std::this_thread::get_id() << std::endl;

	//记录执行任务时刻
	auto lastTime = std::chrono::high_resolution_clock().now();

	//线程函数应该一直从任务队列里取任务 执行任务
	for (;;)
	{
		std::shared_ptr<Task> task;
		{
			//1.获取锁
			std::unique_lock<std::mutex> lock(taskQueMtx_);

			std::cout << std::this_thread::get_id() << "尝试获取任务..." << std::endl;

			//cached模式下  有可能已经创建了很多线程，但是空闲时间超过了60秒
			//应该将多余的线程结束回收掉 【超过initThreadSize_数量的线程要进行回收】
			//当前时间 - 上一次执行任务的时间 > 60s
			if (poolMode_ == PoolMode::MODE_CACHED)
			{
				//每一秒返回一次   怎么区分 超时返回  还是有任务待执行返回
				while (taskSize_ == 0)
				{
					//notEmpty_.wait_for(lock, std::chrono::seconds(1));  //notEmpty_等待一秒钟就会返回 返回值类型为cv_status 超时返回timeout
					//条件变量超时返回
					if (std::cv_status::timeout == notEmpty_.wait_for(lock, std::chrono::seconds(1)))
					{
						auto now = std::chrono::high_resolution_clock().now();
						auto dur = std::chrono::duration_cast<std::chrono::seconds>(now - lastTime);
						if (dur.count() >= THREAD_MAX_IDLE_TIME       //空闲时间超过60秒
							&& curThreadSize_ > initThreadSize_)      //超过initThreadSize_数量的线程需要回收
						{
							//回收当前线程 即进行如下操作：
							//把线程对象从线程池里删除【怎么删除？采用unordered_map  Thread类添加线程ID变量 =》make_pair线程ID变量和线程对象 不要直接使用vector容器】
							//与线程数量相关的变量要进行修改
							threads_.erase(threadId);    //threads_通过threadId删除线程对象
							curThreadSize_--;
							idleThreadSize_--;

							std::cout << "this thread  " << std::this_thread::get_id() << "  exit..." << std::endl;
							return;
						}
					}
				}

			}
			else
			{
				//2.等待notEmpty_条件  【只有任务队列不为空 才能从任务队列里面获取任务】
				notEmpty_.wait(lock, [&]()->bool { return taskQue_.size() > 0; });//条件满足时，不会阻塞，而是继续执行后续代码
			}

			idleThreadSize_--;

			std::cout << std::this_thread::get_id() << "获取任务成功..." << std::endl;

			//从任务队列里面取一个任务出来
			task = taskQue_.front();  //等价于 std::shared_ptr<Task> task = taskQue_.front();
			taskQue_.pop();
			taskSize_--;

			//取完一个任务以后 发现还有多余的任务 就通知其他线程来获取任务
			if (taskQue_.size() > 0)
			{
				notEmpty_.notify_all();
			}

			//3.在notFull_上进行通知
			//取出一个任务之后，任务队列肯定是不满的，在notFull_进行通知，可以往任务队列添加新任务了
			notFull_.notify_all();

		}//在这里就应该把锁释放掉【所以加了一个作用域】
		//如果不在这里把锁释放掉 相当于这个线程要把任务执行完毕之后才把锁释放【任务没执行完，其他的线程拿不到锁，会出现一直只有一个线程工作的情况】
		//也就是说这个锁保证线程取到任务即可 不用等任务执行完毕

		//4.当前线程负责执行这个任务   【任务执行 run】
		if (task != nullptr)
		{
			//task->run();

			//这里任务执行函数 应该满足一下两点要求 即
			//1.执行任务； 2.执行完任务之后的返回值应通过setVal方法给到Result
			//但是现在Task中的run()函数为纯虚函数 没有办法直接提供实现
			//所以需要将run()函数封装一下
			task->exec();    //用户不用提供该方法的实现，依旧只需要提供run()函数的实现
		}

		//任务处理完了 空余的线程++
		idleThreadSize_++;

		//更新线程执行完任务的时刻
		lastTime = std::chrono::high_resolution_clock().now();
	}


}

*/

/*
//第一版  大量重复代码  需要进行重构
void threadPool::threadFunc(int threadId)
{
	//std::cout << "begin threadFunc tid:" << std::this_thread::get_id() << std::endl;
	//std::cout << "end threadFunc tid:" << std::this_thread::get_id() << std::endl;

	//记录执行任务时刻
	auto lastTime = std::chrono::high_resolution_clock().now();

	//线程函数应该一直从任务队列里取任务 执行任务
	for (;;)
	{
		std::shared_ptr<Task> task;
		{
			//1.获取锁
			std::unique_lock<std::mutex> lock(taskQueMtx_);

			std::cout << std::this_thread::get_id() << "尝试获取任务..." << std::endl;

			//cached模式下  有可能已经创建了很多线程，但是空闲时间超过了60秒
			//应该将多余的线程结束回收掉 【超过initThreadSize_数量的线程要进行回收】
			//当前时间 - 上一次执行任务的时间 > 60s
			if (poolMode_ == PoolMode::MODE_CACHED)
			{
				//每一秒返回一次   怎么区分 超时返回  还是有任务待执行返回
				while (taskSize_ == 0)
				{
					//notEmpty_.wait_for(lock, std::chrono::seconds(1));  //notEmpty_等待一秒钟就会返回 返回值类型为cv_status 超时返回timeout
					//条件变量超时返回
					if (std::cv_status::timeout == notEmpty_.wait_for(lock, std::chrono::seconds(1)))
					{
						auto now = std::chrono::high_resolution_clock().now();
						auto dur = std::chrono::duration_cast<std::chrono::seconds>(now - lastTime);
						if (dur.count() >= THREAD_MAX_IDLE_TIME       //空闲时间超过60秒
							&& curThreadSize_ > initThreadSize_)      //超过initThreadSize_数量的线程需要回收
						{
							//回收当前线程 即进行如下操作：
							//把线程对象从线程池里删除【怎么删除？采用unordered_map  Thread类添加线程ID变量 =》make_pair线程ID变量和线程对象 不要直接使用vector容器】
							//与线程数量相关的变量要进行修改
							threads_.erase(threadId);    //threads_通过threadId删除线程对象
							curThreadSize_--;
							idleThreadSize_--;

							std::cout << "this thread  " << std::this_thread::get_id() << "  exit..." << std::endl;
							return;
						}
					}
					//如果没有超时  说明有新任务进来  但是又遇到线程池析构  所以需要在这里进行线程的回收
					if(!isPoolRunning_)
					{
						threads_.erase(threadId);
						std::cout << "this thread  " << std::this_thread::get_id() << "  回收" << std::endl;
						exitCond_.notify_all();  //在exitCond_进行通知
						return;
					}
				}

			}
			else
			{
				//2.等待notEmpty_条件  【只有任务队列不为空 才能从任务队列里面获取任务】
				//notEmpty_.wait(lock, [&]()->bool { return taskQue_.size() > 0; });//条件满足时，不会阻塞，而是继续执行后续代码
				//上面这行代码相当于
				while (taskQue_.size() == 0)
				{
					notEmpty_.wait(lock);
				}

				if (!isPoolRunning_)
				{
					threads_.erase(threadId);
					std::cout << "this thread  " << std::this_thread::get_id() << "  回收" << std::endl;
					exitCond_.notify_all();  //在exitCond_进行通知
					return;
				}
			}

			idleThreadSize_--;

			std::cout << std::this_thread::get_id() << "获取任务成功..." << std::endl;

			//从任务队列里面取一个任务出来
			task = taskQue_.front();  //等价于 std::shared_ptr<Task> task = taskQue_.front();
			taskQue_.pop();
			taskSize_--;

			//取完一个任务以后 发现还有多余的任务 就通知其他线程来获取任务
			if (taskQue_.size() > 0)
			{
				notEmpty_.notify_all();
			}

			//3.在notFull_上进行通知
			//取出一个任务之后，任务队列肯定是不满的，在notFull_进行通知，可以往任务队列添加新任务了
			notFull_.notify_all();

		}//在这里就应该把锁释放掉【所以加了一个作用域】
		//如果不在这里把锁释放掉 相当于这个线程要把任务执行完毕之后才把锁释放【任务没执行完，其他的线程拿不到锁，会出现一直只有一个线程工作的情况】
		//也就是说这个锁保证线程取到任务即可 不用等任务执行完毕

		//4.当前线程负责执行这个任务   【任务执行 run】
		if (task != nullptr)
		{
			//task->run();

			//这里任务执行函数 应该满足一下两点要求 即
			//1.执行任务； 2.执行完任务之后的返回值应通过setVal方法给到Result
			//但是现在Task中的run()函数为纯虚函数 没有办法直接提供实现
			//所以需要将run()函数封装一下
			task->exec();    //用户不用提供该方法的实现，依旧只需要提供run()函数的实现
		}

		//任务处理完了 空余的线程++
		idleThreadSize_++;

		//更新线程执行完任务的时刻
		lastTime = std::chrono::high_resolution_clock().now();
	}

	threads_.erase(threadId);
	std::cout << "this thread  " << std::this_thread::get_id() << "  回收" << std::endl;
	exitCond_.notify_all();  //在exitCond_进行通知
	return;
}
*/

/*
//将重复的代码合并
//依旧有问题  在测试的时候，可能出现  执行任务的线程没有正确的析构  的情况
//造成这种问题的原因在于 对std::unique_lock<std::mutex> lock(taskQueMtx_);这把锁的争夺   谁先获得这把锁？？？
//原因分析：
//现有线程函数逻辑 ： while(isPoolRunning_)  -》 获取锁  -》 任务队列中的任务数量taskSize_ == 0时，不论是FIXED还是CACHED模式，都需要进入等待状态【即notEmpty_.wait(lock);】 -》 当有任务时，则进行 取任务执行任务 操作，

//线程池析构如下： 只考虑了线程的两种状态  
//情况一：在执行线程池析构代码前，线程处于等待状态  
//       则运行到第2步时，在notEmpty_上等待的线程会被唤醒，唤醒之后从等待状态转变到阻塞状态，获取锁之后，变为就绪状态，继续向下运行，这时isPoolRunning_为false，进行线程回收
//情况二：在执行线程池析构代码前，线程处于任务执行状态 【即task->exec()】
//       则在第3步获取锁之后，在第4步中发现线程池不为空，则释放锁，进入等待状态，等任务执行完毕之后，跳出while循环，发现isPoolRunning_为false之后，不会进入while循环，最后进行线程回收
//情况三：在执行线程池析构代码前，线程刚刚进入while(isPoolRunning_)循环  此时面临谁先获取锁的问题
//      【1】.线程池析构函数先获取锁  【锁+双重判断】 (在线程函数里获取锁之后直接判断isPoolRunning_是否为false，如果是false，直接进行线程回收【这样写的话可行，但是代码会显得重复，直接改为 while (!isPoolRunning_ && taskSize_ == 0)即可】)
//          在第4步中发现线程池不为空，则释放锁，进入等待状态 -》 线程函数获取到锁 -》任务数量为0，notEmpty_.wait(lock)进入等待 -》此时线程池析构运行到第4步，再也不会有notify唤醒 睡在notEmpty_上的线程了 进而造成死锁
//      【2】.线程函数先获取锁       【析构函数第2、3步调换即可解决】
//          线程函数获取到锁 -》任务数量为0，notEmpty_.wait(lock)进入等待 -》析构函数获取锁 -》线程池不为空，释放锁，进入等待状态 -》没有notify唤醒 睡在notEmpty_上的线程
//【总结：notEmpty_上的线程不会被notify了】
//![](802E20E5A0DBDDC23F1089C2F4AB3BC8_1.png;;;0.02672,0.02752)

//代码修改如下：
void threadPool::threadFunc(int threadId)
{
	//记录执行任务时刻
	auto lastTime = std::chrono::high_resolution_clock().now();

	//线程函数应该一直从任务队列里取任务 执行任务
	while(isPoolRunning_)
	{
		std::shared_ptr<Task> task;
		{
			//1.获取锁
			std::unique_lock<std::mutex> lock(taskQueMtx_);

			std::cout << std::this_thread::get_id() << "尝试获取任务..." << std::endl;

			// if (!isPoolRunning_)
			//{
			//	threads_.erase(threadId);
			//	std::cout << "this thread  " << std::this_thread::get_id() << "  回收" << std::endl;
			//	exitCond_.notify_all();  //在exitCond_进行通知
			//	return;
			//}
			while (isPoolRunning_ && taskSize_ == 0)
			{
				//cached模式下  有可能已经创建了很多线程，但是空闲时间超过了60秒
				//应该将多余的线程结束回收掉 【超过initThreadSize_数量的线程要进行回收】
				//当前时间 - 上一次执行任务的时间 > 60s
				//每一秒返回一次   怎么区分 超时返回  还是有任务待执行返回
				if (poolMode_ == PoolMode::MODE_CACHED)
				{
					//notEmpty_.wait_for(lock, std::chrono::seconds(1));  //notEmpty_等待一秒钟就会返回 返回值类型为cv_status 超时返回timeout
					//条件变量超时返回
					if (std::cv_status::timeout == notEmpty_.wait_for(lock, std::chrono::seconds(1)))
					{
						auto now = std::chrono::high_resolution_clock().now();
						auto dur = std::chrono::duration_cast<std::chrono::seconds>(now - lastTime);
						if (dur.count() >= THREAD_MAX_IDLE_TIME       //空闲时间超过60秒
							&& curThreadSize_ > initThreadSize_)      //超过initThreadSize_数量的线程需要回收
						{
							//回收当前线程 即进行如下操作：
							//把线程对象从线程池里删除【怎么删除？采用unordered_map  Thread类添加线程ID变量 =》make_pair线程ID变量和线程对象 不要直接使用vector容器】
							//与线程数量相关的变量要进行修改
							threads_.erase(threadId);    //threads_通过threadId删除线程对象
							curThreadSize_--;
							idleThreadSize_--;

							std::cout << "this thread  " << std::this_thread::get_id() << "  exit..." << std::endl;
							return;
						}
					}
				}
				else
				{
					//2.等待notEmpty_条件  【只有任务队列不为空 才能从任务队列里面获取任务】
					notEmpty_.wait(lock);
				}
				//if (!isPoolRunning_)
				//{
				//	threads_.erase(threadId);
				//	std::cout << "this thread  " << std::this_thread::get_id() << "  回收" << std::endl;
				//	exitCond_.notify_all();  //在exitCond_进行通知
				//	return;
				//}
			}
			//线程池结束 回收线程资源
			if (!isPoolRunning_)
			{
				break;
			}

			idleThreadSize_--;

			std::cout << std::this_thread::get_id() << "获取任务成功..." << std::endl;

			//从任务队列里面取一个任务出来
			task = taskQue_.front();  //等价于 std::shared_ptr<Task> task = taskQue_.front();
			taskQue_.pop();
			taskSize_--;

			//取完一个任务以后 发现还有多余的任务 就通知其他线程来获取任务
			if (taskQue_.size() > 0)
			{
				notEmpty_.notify_all();
			}

			//3.在notFull_上进行通知
			//取出一个任务之后，任务队列肯定是不满的，在notFull_进行通知，可以往任务队列添加新任务了
			notFull_.notify_all();

		}//在这里就应该把锁释放掉【所以加了一个作用域】
		//如果不在这里把锁释放掉 相当于这个线程要把任务执行完毕之后才把锁释放【任务没执行完，其他的线程拿不到锁，会出现一直只有一个线程工作的情况】
		//也就是说这个锁保证线程取到任务即可 不用等任务执行完毕

		//4.当前线程负责执行这个任务   【任务执行 run】
		if (task != nullptr)
		{
			//task->run();

			//这里任务执行函数 应该满足一下两点要求 即
			//1.执行任务； 2.执行完任务之后的返回值应通过setVal方法给到Result
			//但是现在Task中的run()函数为纯虚函数 没有办法直接提供实现
			//所以需要将run()函数封装一下
			task->exec();    //用户不用提供该方法的实现，依旧只需要提供run()函数的实现
			std::cout << "task exec" << std::endl;
		}

		//任务处理完了 空余的线程++
		idleThreadSize_++;

		//更新线程执行完任务的时刻
		lastTime = std::chrono::high_resolution_clock().now();
	}

	threads_.erase(threadId);
	std::cout << "this thread  " << std::this_thread::get_id() << "  回收" << std::endl;
	exitCond_.notify_all();  //在exitCond_进行通知
	return;
}
*/

//线程资源回收的两种设计：
//当线程池出作用域析构时，【1】如果任务队列中还有未执行的任务，执行完剩余的任务再析构
//                      【2】不等剩余的任务执行完毕 直接析构 (上一版的代码就是这种情况)
//实现第一种设计  进行代码修改：
//考虑一种情况  线程函数还没进入while (isPoolRunning_)或者while (isPoolRunning_ && taskSize_ == 0)，线程池进行析构了，即isPoolRunning_置为false，那线程函数不可能去执行任务
void threadPool::threadFunc(int threadId)
{
	//记录执行任务时刻
	auto lastTime = std::chrono::high_resolution_clock().now();

	//线程函数应该一直从任务队列里取任务 执行任务
	//while (isPoolRunning_)   这句代码改为 死循环for(;;)
	for(;;)   //所有任务必须全部执行完，线程池才回收线程资源
	{
		std::shared_ptr<Task> task;
		{
			//1.获取锁
			std::unique_lock<std::mutex> lock(taskQueMtx_);

			std::cout << std::this_thread::get_id() << "尝试获取任务..." << std::endl;

			// if (!isPoolRunning_)
			//{
			//	threads_.erase(threadId);
			//	std::cout << "this thread  " << std::this_thread::get_id() << "  回收" << std::endl;
			//	exitCond_.notify_all();  //在exitCond_进行通知
			//	return;
			//}
			
			//while (isPoolRunning_ && taskSize_ == 0)
			while (taskSize_ == 0)
			{
				if (!isPoolRunning_)
				{
					threads_.erase(threadId);
					std::cout << "this thread  " << std::this_thread::get_id() << "  回收" << std::endl;
					exitCond_.notify_all();  //在exitCond_进行通知
					return;
				}
				//cached模式下  有可能已经创建了很多线程，但是空闲时间超过了60秒
				//应该将多余的线程结束回收掉 【超过initThreadSize_数量的线程要进行回收】
				//当前时间 - 上一次执行任务的时间 > 60s
				//每一秒返回一次   怎么区分 超时返回  还是有任务待执行返回
				if (poolMode_ == PoolMode::MODE_CACHED)
				{
					//notEmpty_.wait_for(lock, std::chrono::seconds(1));  //notEmpty_等待一秒钟就会返回 返回值类型为cv_status 超时返回timeout
					//条件变量超时返回
					if (std::cv_status::timeout == notEmpty_.wait_for(lock, std::chrono::seconds(1)))
					{
						auto now = std::chrono::high_resolution_clock().now();
						auto dur = std::chrono::duration_cast<std::chrono::seconds>(now - lastTime);
						if (dur.count() >= THREAD_MAX_IDLE_TIME       //空闲时间超过60秒
							&& curThreadSize_ > initThreadSize_)      //超过initThreadSize_数量的线程需要回收
						{
							//回收当前线程 即进行如下操作：
							//把线程对象从线程池里删除【怎么删除？采用unordered_map  Thread类添加线程ID变量 =》make_pair线程ID变量和线程对象 不要直接使用vector容器】
							//与线程数量相关的变量要进行修改
							threads_.erase(threadId);    //threads_通过threadId删除线程对象
							curThreadSize_--;
							idleThreadSize_--;

							std::cout << "this thread  " << std::this_thread::get_id() << "  exit..." << std::endl;
							return;
						}
					}
				}
				else
				{
					//2.等待notEmpty_条件  【只有任务队列不为空 才能从任务队列里面获取任务】
					notEmpty_.wait(lock);
				}
				//if (!isPoolRunning_)
				//{
				//	threads_.erase(threadId);
				//	std::cout << "this thread  " << std::this_thread::get_id() << "  回收" << std::endl;
				//	exitCond_.notify_all();  //在exitCond_进行通知
				//	return;
				//}
			}
			//线程池结束 回收线程资源
			//if (!isPoolRunning_)
			//{
			//	break;
			//}

			idleThreadSize_--;

			std::cout << std::this_thread::get_id() << "获取任务成功..." << std::endl;

			//从任务队列里面取一个任务出来
			task = taskQue_.front();  //等价于 std::shared_ptr<Task> task = taskQue_.front();
			taskQue_.pop();
			taskSize_--;

			//取完一个任务以后 发现还有多余的任务 就通知其他线程来获取任务
			if (taskQue_.size() > 0)
			{
				notEmpty_.notify_all();
			}

			//3.在notFull_上进行通知
			//取出一个任务之后，任务队列肯定是不满的，在notFull_进行通知，可以往任务队列添加新任务了
			notFull_.notify_all();

		}//在这里就应该把锁释放掉【所以加了一个作用域】
		//如果不在这里把锁释放掉 相当于这个线程要把任务执行完毕之后才把锁释放【任务没执行完，其他的线程拿不到锁，会出现一直只有一个线程工作的情况】
		//也就是说这个锁保证线程取到任务即可 不用等任务执行完毕

		//4.当前线程负责执行这个任务   【任务执行 run】
		if (task != nullptr)
		{
			//task->run();

			//这里任务执行函数 应该满足一下两点要求 即
			//1.执行任务； 2.执行完任务之后的返回值应通过setVal方法给到Result
			//但是现在Task中的run()函数为纯虚函数 没有办法直接提供实现
			//所以需要将run()函数封装一下
			task->exec();    //用户不用提供该方法的实现，依旧只需要提供run()函数的实现
			std::cout << "task exec" << std::endl;
		}

		//任务处理完了 空余的线程++
		idleThreadSize_++;

		//更新线程执行完任务的时刻
		lastTime = std::chrono::high_resolution_clock().now();
	}

	//threads_.erase(threadId);
	//std::cout << "this thread  " << std::this_thread::get_id() << "  回收" << std::endl;
	//exitCond_.notify_all();  //在exitCond_进行通知
	//return;
}


#endif

































#if 0
#include "ThreadPool.h"


const int TASK_MAX_THRESHOLD = INT32_MAX;
const int THREAD_MAX_THRESHOLD = 1024;
const int THREAD_MAX_IDLE_TIME = 60; // 单位：秒


///////////////////////////////////ThreadPool线程池方法实现/////////////////////////////////////

// 线程池构造
ThreadPool::ThreadPool()
	: initThreadSize_(0)
	, curThreadSize_(0)
	, idleThreadSize_(0)
	, threadSizeThreshold_(THREAD_MAX_THRESHOLD)
	, taskSize_(0)
	, taskQueMaxThreshold_(TASK_MAX_THRESHOLD)
	, poolMode_(PoolMode::MODE_FIXED)
	, isPoolRunning_(false)
{
}

// 线程池析构
ThreadPool::~ThreadPool()
{
	isPoolRunning_ = false;
	notEmpty_.notify_all();
	// 等待线程池里面所有的线程结束
	// 有两种状态：等待 & 正在执行任务中
	std::unique_lock<std::mutex> lock(taskQueMtx_);
	exitCond_.wait(lock, [&]()->bool { return threads_.size() == 0; });
}

// 设置线程池的工作模式
void ThreadPool::setMode(PoolMode mode)
{
	if (checkRunningState()) // 启动之后禁止设置
		return;
	poolMode_ = mode;
}

// 设置task任务队列上限阈值
void ThreadPool::setTaskQueMaxThreshold(int threshold)
{
	if (checkRunningState()) // 启动之后禁止设置
		return;
	taskQueMaxThreshold_ = threshold;
}

// 设置线程池cached模式下线程阈值
void ThreadPool::setThreadSizeThreshold(int threshold)
{
	if (checkRunningState()) // 启动之后禁止设置
		return;
	if (poolMode_ == PoolMode::MODE_CACHED)
		threadSizeThreshold_ = threshold;
}

// 给线程池提交任务：用户调用该接口，传入任务对象，生产任务
Result ThreadPool::submitTask(std::shared_ptr<Task> sp)
{
	// 获取锁
	std::unique_lock<std::mutex> lock(taskQueMtx_);

	// 线程的通信  等待任务队列有空余
	// wait：一直等   wait_for：等一段时间   wait_until：等到某个时间点
	// 用户提交任务，最长不能阻塞超过1s，否则判断提交任务失败，返回
	if (!notFull_.wait_for(lock, std::chrono::seconds(1),
		[&]()->bool { return taskQue_.size() < taskQueMaxThreshold_; }))
	{
		// 表示notFull_等待1s钟，条件依然没有满足
		std::cerr << "task queue is full, submit task fail." << std::endl;

		// Task和Result返回谁？ 线程执行完Task，Task对象就被析构掉了
		// 随着Task被执行完，Task对象没了，依赖于Task对象的Result对象也没了，所以下面方法一不行
		// 方法一：return task->getResult();		方法二：return Result(task);
		return Result(sp, false);
	}


	// 如果有空余，把任务放入任务队列中
	taskQue_.emplace(sp);
	taskSize_++;

	// 因为新放了任务，任务队列肯定不空了，在notEmpty_上进行通知，赶快分配线程执行任务
	notEmpty_.notify_all();

	// cached模式下，任务处理比较紧急	场景：小而快的任务 
	// 需要根据任务数量和空闲线程的数量，判断是否需要创建新的线程出来
	if (poolMode_ == PoolMode::MODE_CACHED
		&& taskSize_ > idleThreadSize_
		&& curThreadSize_ < threadSizeThreshold_)
	{
		std::cout << ">>> create new thread..." << std::endl;

		// 创建新的线程对象
		auto ptr = std::make_unique<Thread>(std::bind(&ThreadPool::threadFunc, this, std::placeholders::_1));
		int threadId = ptr->getId();
		threads_.emplace(threadId, std::move(ptr));

		// 启动线程
		threads_[threadId]->start();

		// 修改线程个数相关的变量
		curThreadSize_++;
		idleThreadSize_++;
	}


	// 返回任务的Result对象
	return Result(sp, true);
}

// 开启线程池
void ThreadPool::start(int initThreadSize)
{
	// 设置线程池的运行状态
	isPoolRunning_ = true;

	// 记录初始线程个数
	initThreadSize_ = initThreadSize;
	curThreadSize_ = initThreadSize;

	// 创建线程对象
	for (int i = 0; i < initThreadSize_; ++i)
	{
		// 创建thread线程对象的时候，把线程函数给到thread线程对象
		auto ptr = std::make_unique<Thread>(std::bind(&ThreadPool::threadFunc, this, std::placeholders::_1));
		int threadId = ptr->getId();
		threads_.emplace(threadId, std::move(ptr));
	}

	// 启动所有线程
	for (int i = 0; i < initThreadSize_; ++i)
	{
		threads_[i]->start(); // 需要去执行一个线程函数
		idleThreadSize_++;    // 记录初始空闲线程的数量
	}
}

// 定义线程函数	线程池的所有线程从任务队列里面消费任务
void ThreadPool::threadFunc(int threadId)	// 线程函数返回，相应的线程也就结束了
{
	auto lastTime = std::chrono::high_resolution_clock::now();

	while (isPoolRunning_)
	{
		std::shared_ptr<Task> task;
		{
			// 先获取锁
			std::unique_lock<std::mutex> lock(taskQueMtx_);

			std::cout << std::this_thread::get_id() << "尝试获取任务..." << std::endl;

			while (taskQue_.size() == 0)
			{
				/*
				cached模式下，有可能已经创建了很多的线程
				但是空闲时间超过THREAD_MAX_IDLE_TIME = 60s，应该把多余的线程结束回收掉
				多余的线程：超过initThreadSize_数量的线程
				当前时间 - 上一次线程执行的时间 > THREAD_MAX_IDLE_TIME
				*/
				if (poolMode_ == PoolMode::MODE_CACHED)
				{
					// 每一秒钟查询一次：条件变量，超时返回
					if (std::cv_status::timeout ==
						notEmpty_.wait_for(lock, std::chrono::seconds(1)))
					{
						auto now = std::chrono::high_resolution_clock::now();
						auto dur = std::chrono::duration_cast<std::chrono::seconds>(now - lastTime);
						if (dur.count() > THREAD_MAX_IDLE_TIME
							&& curThreadSize_ > initThreadSize_)
						{
							// 回收当前线程
							// 记录线程数量的相关变量的值修改
							// 把线程对象从线程列表容器中删除
							// threadFunc 通过 threadId 删除对应 thread 对象
							threads_.erase(threadId);
							curThreadSize_--;
							idleThreadSize_--;

							std::cout << "thread id:" << std::this_thread::get_id() << " exit!" << std::endl;
							return;
						}
					}
				}
				else
				{
					// 等待notEmpty条件
					notEmpty_.wait(lock);
				}

				// 线程池要结束，回收线程资源
				if (!isPoolRunning_)
				{
					threads_.erase(threadId);
					std::cout << "thread id:" << std::this_thread::get_id() << " exit!" << std::endl;
					exitCond_.notify_all();
					return; // 结束线程函数，就是结束当前线程了!
				}
			}

			idleThreadSize_--;

			std::cout << std::this_thread::get_id() << "获取任务成功..." << std::endl;

			// 从任务队列中取一个任务出来
			task = taskQue_.front();
			taskQue_.pop();
			taskSize_--;

			// 如果依然有剩余任务，继续通知其它得线程执行任务
			if (taskQue_.size() > 0)
				notEmpty_.notify_all();

			// 取出一个任务，进行通知，通知可以继续提交生产任务
			notFull_.notify_all();

		}// 取出任务之后要把锁释放掉给别人用！之后再执行

		// 当前线程负责执行这个任务
		if (task != nullptr)
		{
			// task->run();
			// 执行任务；把任务的返回值通过setVal方法给到Result
			task->exec();
		}
		idleThreadSize_++;
		lastTime = std::chrono::high_resolution_clock::now(); // 更新线程执行完任务的时间
	}

	// 线程池要结束，回收线程资源
	threads_.erase(threadId);
	std::cout << "thread id:" << std::this_thread::get_id() << " exit!" << std::endl;
	exitCond_.notify_all();
	return; // 结束线程函数，就是结束当前线程了!
}

bool ThreadPool::checkRunningState() const
{
	return isPoolRunning_;
}


///////////////////////////////////Thread线程方法实现/////////////////////////////////////

int Thread::generateId_ = 0;

// 线程构造
Thread::Thread(ThreadFunc func)
	: func_(func)
	, threadId_(generateId_++)
{
}

// 线程析构
Thread::~Thread() {}

// 启动线程
void Thread::start()
{
	// 创建一个线程来执行一个线程函数
	std::thread t(func_, threadId_); // 线程对象t 线程函数func_
	t.detach();	// 设置分离线程，要不然这里t出了函数右括号生命就结束了
}

// 获取线程id
int Thread::getId() const
{
	return threadId_;
}


///////////////////////////////////Task方法实现/////////////////////////////////////

Task::Task() : result_(nullptr) {}

void Task::exec()
{
	if (result_ != nullptr)
		result_->setVal(run());	// 这里run发生多态调用，执行完通过setVal设置到result_
}

void Task::setResult(Result* res)
{
	result_ = res;
}


///////////////////////////////////Result方法的实现/////////////////////////////////////

Result::Result(std::shared_ptr<Task> task, bool isValid)
	: task_(task)
	, isValid_(isValid)
{
	task->setResult(this);
}

// setVal方法，设置任务执行完的返回值
void Result::setVal(Any any) // threadFunc最后的task->exec();中调用
{
	// 存储task的返回值
	this->any_ = std::move(any);
	sem_.post(); // 已经获取的任务的返回值，增加信号量资源
}

// get方法，用户调用这个方法获取task的返回值
Any Result::get()
{
	if (!isValid_)
		return "";
	sem_.wait(); // task任务如果没有执行完，这里会阻塞用户的线程
	return std::move(any_);
}
#endif

