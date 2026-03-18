#if 1
#ifndef THREADPOOL_H
#define THREADPOOL_H
#include <vector>
#include <queue>
#include <memory>
#include <atomic>
#include <mutex>
#include <functional>
#include <condition_variable>
#include <memory>
#include <unordered_map>

//![](02151A21FC03940FEF48780961482F85.png;;;0.01464,0.01536)
//自定义Any类型  可以接收 任意类型 的数据       c++17提供了any类型
//任意类型  =》 模板    可以接收任意类型【继承多态思想， 基类指针可以指向继承类对象】
class Any
{
public:

	Any() = default;
	~Any() = default;

	//unique_ptr 将带左值引用的拷贝构造函数和赋值重载函数都删除了  只保留了带右值引用的拷贝构造函数和赋值重载函数
	Any(const Any&) = delete;
	Any& operator=(const Any&) = delete;
	
	Any(Any&&) = default;
	Any& operator=(Any&&) = default;

	//该构造函数使得Any可以接收任意类型的数据    因为是任意类型 所以要是模板 T类型
	template<typename T>
	Any(T data) : base_(std::make_unique<Derive<T>>(data)) { }

	//将Any对象里存储的数据data提取出来     以T类型返回
	template<typename T>
	T cast_()
	{
		//使用 dynamic_cast 将基类指针 转换为 派生类指针 
		Derive<T>* pd = dynamic_cast<Derive<T>*>(base_.get());   //这里的get函数一定要使用   dynamic_cast操作的是原始指针Base*  
																 //std::unique_ptr 没有提供隐式转换到原始指针的运算符，因此你必须显式调用 ptr_.get() 来获取它所管理的指针。
																 //如果直接写 dynamic_cast<Derive<T>*>(ptr_)，编译器会报错，因为无法将 std::unique_ptr<Base> 转换为指针类型。
		if (pd == nullptr)
			throw "Type mismatch! ";

		return pd->data_;
	}
private:
	//定义一个基类  
	//这个基类的作用：主要是通过该基类定义一个基类指针  以便指向继承类对象  继承类里才要有一个成员变量表示所要接收的任意数据类型
	class Base
	{
	public:
		virtual ~Base() = default; 
	};

	//继承类 
	template<typename T>
	class Derive : public Base
	{
	public:
		Derive(T data) : data_(data) { }
		T data_; //保存 任意类型的数据  【因为要接收任意数据类型，所以要设计成模板】
	};

private:
	//定义一个基类指针
	std::unique_ptr<Base> base_;
};

//自定义信号量实现    资源计数  mutex  条件变量   c++20新特性提供了信号量实现
//资源计数resLimit_作为一个共享变量，所有线程都会并发读写它，信号量的核心就是保证resLimit_的原子性
class Semaphore 
{
public:
	Semaphore(int resLimit = 0) 
		: resLimit_(resLimit) 
	{ }
	~Semaphore() = default;

	//获取一个信号量资源
	void wait()
	{
		std::unique_lock<std::mutex> lock(mtx_);
		//等待信号量有资源   当没有资源时，就阻塞当前线程
		cond_.wait(lock, [&]()->bool { return resLimit_ > 0; });
		resLimit_--;
	}

	//增加一个信号量资源
	void post()
	{
		std::unique_lock<std::mutex> lock(mtx_);
		resLimit_++;
		cond_.notify_all();
	}
private:
	int resLimit_;    //表示资源计数
	std::mutex mtx_;  //
	std::condition_variable cond_;
};

//Task的前置声明
class Task;

//Result类   实现【接收】【提交到线程池里的 task任务 执行完成后的返回值类型Result】  
//![](5634E3F0F9FFACBBC6E18691FBDBC334.png;;;0.01440,0.01642)
class Result
{
public:
	Result(std::shared_ptr<Task> task, bool isValid = true);
	~Result() = default;

	//获取任务执行完的返回值
	void setVal(Any any);

	//用户调用该方法 获取任务的返回值
	Any get();
private:
	Any any_;    //存储任务的返回值
	Semaphore sem_;  //线程通信信号量    
	std::shared_ptr<Task> task_;  //指向 对应获取返回值的 task对象
	std::atomic_bool isValid_;    //返回值是否有效
};


//任务抽象基类 Task
//需要给用户提供统一的任务调用方法  采用多态的思想 
class Task
{
public:
	Task();
	~Task() = default;

	//执行函数   将run函数包装一下
	void exec();

	void setResult(Result* res);

	//用户可以自定义任务类型  
	//这个任务类型 需要从  该任务抽象基类【即此处的抽象基类Task】继承而来 
	//接着用户可以重写run()方法  最终实现自定义的任务处理
	virtual Any run() = 0;

private:
	Result* result_;
};

//线程池的两种模式   
//不要直接使用enum   c++新特性提供了enum class
//如果有两个不同的枚举类型  但是它们的枚举项是相同的  都是MODE_FIXED,  MODE_CACHED,  
//                               如果直接使用枚举项，不知道使用的是哪个类型的枚举项
//![](EC0CF86A761BEC2EE5A8BFD4D8F7ACEF.png;;;0.02166,0.01425)
enum class PoolMode
{
	MODE_FIXED,    //模式一  线程数量固定
	MODE_CACHED,   //模式二  线程数量可以动态增长 【并不是可以一直增长 需要设置最大值】
};


//线程类型
class Thread
{
public:
	//线程函数对象类型
	using ThreadFunc = std::function<void(int)>;
	//线程构造
	Thread(ThreadFunc func);

	//线程析构
	~Thread();

	//获取线程ID
	int getId() const;

	//线程开始
	void start();
private:
	ThreadFunc func_;
	static int generateId_;
	int threadId_;
};


//线程池类型
class threadPool
{
public:
	//线程池构造
	threadPool();

	//线程池析构
	~threadPool();

	//设置当前线程池的工作模式
	void setMode(PoolMode mode);

	//设置初始线程数量 -.-
	//void setInitThreadSize(size_t size); 

	//设置task任务队列上限阈值
	void setTaskQueMaxThreshold(size_t threshold);

	//给线程池提交任务
	Result submitTask(std::shared_ptr<Task> sp);

	//设置线程数量上限阈值
	void setThreadMaxSizeThreshold(size_t threshold);

	//开启线程池
	void start(size_t initThreadSize = 4);

	//对于线程池 不希望用户可以对其直接进行【拷贝构造】和【赋值】操作
	//所以此处将 拷贝构造函数   和   赋值重载函数  delete掉
	threadPool(const threadPool&) = delete;
	threadPool& operator=(const threadPool&) = delete;
private:
	//定义线程函数
	void threadFunc(int threadId);

	//检查pool的运行状态
	bool checkRunningState() const;
private:
	//首先需要一个容器存放多个线程
	std::unordered_map<int,std::unique_ptr<Thread>> threads_;	//线程队列  //std::vector<std::unique_ptr<Thread>> threads_;   //线程队列    【对std::vector<Thread*> threads_; 进行优化】
	size_t initThreadSize_;       //初始的线程数量
	std::atomic_int curThreadSize_; //记录当前线程池里的线程数量
	size_t threadSizeThreshold_;  //线程数量上限阈值
	std::atomic_uint idleThreadSize_; //记录空闲线程的数量

	std::queue<std::shared_ptr<Task>> taskQue_;   //任务队列     【这是不行的 std::queue<Task*> taskQue_;】如果用户传入一个临时对象的话，在出调用语句后，临时对象会析构，此时的裸指针指向一个空的内存，无法进行后续操作
	std::atomic_uint taskSize_;   //当前任务队列中的任务数量  需要保证线程安全  采用原子类型即可   不需要互斥锁【互斥锁太“重”】
	size_t taskQueMaxThreshold_;    //任务数量上限阈值

	std::mutex taskQueMtx_;  //保证任务队列的线程安全
	std::condition_variable notFull_;    //表示任务队列不满
	std::condition_variable notEmpty_;   //表示任务队列不空
	std::condition_variable exitCond_;   //等待线程回收

	PoolMode poolMode_;  //当前线程池的工作模式
	std::atomic_bool isPoolRunning_;  //表示当前线程池的启动状态

};

#endif // !THREADPOOL_H
//![](2CC18901AE04EEC6E3F931865F76B49B.png;;;0.03650,0.03581)

#endif








#if 0
#ifndef THREADPOOL_H
#define THREADPOOL_H

#include <atomic>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <thread>
#include <unordered_map>
#include <vector>

// Any类型：可以接收任意数据的类型
class Any
{
public:
	Any() = default;
	~Any() = default;

	// Any的成员变量unique_ptr类型默认就没有左值的拷贝和赋值，只有右值的，这里列出来更清晰
	Any(const Any&) = delete;
	Any& operator=(const Any&) = delete;
	Any(Any&&) = default;
	Any& operator=(Any&&) = default;

	// 这个构造函数可以让Any类型接收任意其它的数据
	template<typename T>  // e.g. T:int    Derive<int>
	Any(T data) : base_(std::make_unique<Derive<T>>(data)) {}

	// 这个方法能把Any对象里面存储的data数据提取出来
	template<typename T>
	T cast_()
	{
		// 从base_指针找到它所指向的Derive对象，从它里面取出data成员变量
		// 基类指针 转成-> 派生类指针：RTTI  dynamic_cast
		Derive<T>* pd = dynamic_cast<Derive<T>*>(base_.get());
		if (pd == nullptr)
			throw "Type mismatch!";
		return pd->data_;
	}

private:
	// 基类类型
	class Base
	{
	public:
		virtual ~Base() = default;
	};

	// 派生类类型
	template<typename T>
	class Derive : public Base
	{
	public:
		Derive(T data) : data_(data) {}
		T data_; // 保存任意的类型
	};
private:
	// 定义一个基类的指针
	std::unique_ptr<Base> base_;
};


// 实现一个信号量类
class Semaphore
{
public:
	Semaphore(int value = 0) : count_(value) {}
	~Semaphore() = default;

	// 获取一个信号量资源
	void wait()
	{
		std::unique_lock<std::mutex> lock(mtx_);
		// 等待信号量有资源，没有资源的话，会阻塞当前线程
		cond_.wait(lock, [&]()->bool { return count_ > 0; });
		count_--;
	}

	// 增加一个信号量资源
	void post()
	{
		std::unique_lock<std::mutex> lock(mtx_);
		count_++;
		cond_.notify_all();
	}

private:
	int count_;
	std::mutex mtx_;
	std::condition_variable cond_;
};


// Task类型的前置声明
class Task;

// 实现接收提交到线程池的Task任务执行完成后的返回值类型Result
class Result
{
public:
	Result(std::shared_ptr<Task> task, bool isValid = true);
	~Result() = default;

	// setVal方法，设置任务执行完的返回值
	void setVal(Any any);

	// get方法，用户调用这个方法获取task的返回值
	Any get();

private:
	Any any_; // 存储任务的返回值
	Semaphore sem_; // 线程通信信号量
	std::shared_ptr<Task> task_; // 指向对应获取返回值的任务对象
	std::atomic_bool isValid_; // 返回值是否有效
};


// 任务抽象基类
class Task
{
public:
	Task();
	~Task() = default;

	void exec();
	void setResult(Result* res);

	// 用户可以自定义任意任务类型，从Task继承，重写run方法，实现自定义任务处理
	virtual Any run() = 0;
private:
	Result* result_;	// Result > Task 的生命周期
};


// 线程池支持的模式
enum class PoolMode
{
	MODE_FIXED,		// 固定数量的线程
	MODE_CACHED,	// 线程数量可动态增长
};


// 线程类型
class Thread
{
public:
	using ThreadFunc = std::function<void(int)>;

	// 线程构造
	Thread(ThreadFunc func);

	// 线程析构
	~Thread();

	// 启动线程
	void start();

	// 获取线程id
	int getId() const;

private:
	ThreadFunc func_;
	static int generateId_;
	int threadId_; // 保存线程id
};


// 线程池类型
class ThreadPool
{
public:
	// 线程池构造
	ThreadPool();

	// 线程池析构
	~ThreadPool();

	// 设置线程池的工作模式
	void setMode(PoolMode mode);

	// 设置task任务队列上限阈值
	void setTaskQueMaxThreshold(int threshold);

	// 设置线程池cached模式下线程阈值
	void setThreadSizeThreshold(int threshold);

	// 给线程池提交任务
	Result submitTask(std::shared_ptr<Task> sp);

	// 开启线程池
	void start(int initThreadSize = std::thread::hardware_concurrency());

	ThreadPool(const ThreadPool&) = delete;
	ThreadPool& operator=(const ThreadPool&) = delete;

private:
	// 定义线程函数，写在ThreadPool中方便访问其定义的私有变量
	void threadFunc(int threadId);

	// 检查pool的运行状态
	bool checkRunningState() const;

private:
	std::unordered_map<int, std::unique_ptr<Thread>> threads_; // 线程列表

	int initThreadSize_; // 初始的线程数量
	int threadSizeThreshold_; // 线程数量上限阈值
	std::atomic_int curThreadSize_; // 记录当前线程池里面的线程数量
	std::atomic_int idleThreadSize_; // 记录空闲的线程数量

	std::queue<std::shared_ptr<Task>> taskQue_; // 任务队列
	std::atomic_int taskSize_; // 任务的数量
	int taskQueMaxThreshold_; // 任务队列数量上限阈值

	std::mutex taskQueMtx_; // 保证任务队列的线程安全
	std::condition_variable notFull_; // 表示任务队列不满
	std::condition_variable notEmpty_; // 表示任务队列不空
	std::condition_variable exitCond_; // 等待线程资源全部回收

	PoolMode poolMode_; // 当前线程池的工作模式
	std::atomic_bool isPoolRunning_; // 表示当前线程池的启动状态
};
#endif
#endif

































































































































