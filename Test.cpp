#include "threadpool.h"
#include <iostream>
#include <thread>
#include <chrono>
// #include <any>
using namespace std;
using uLong = unsigned long long;
/*
某些情况下是需要获取各个线程执行任务的返回值的  所以不能只考虑返回值void的情况
一个简单的例子 从1加到30000
thread1  1+2+...+10000
thread2  10001+...+20000
...
.
.
.
主线程负责给每一个线程分配计算区间，同时等待他们返回计算结果，然后进行合并最终的结果
*/
//针对需要返回值的情况【返回值类型有可能是int long char等】   所以需要设计一种可以接收 任何类型 的类Any   
//c++17里提供了any类   与Python和Java中的Object[是所有其他类类型的【基类】]类似
//any类的设计思想 利用继承多态
/*

*/
class MyTask : public Task
{
public:
    MyTask(int begin, int end)
        : begin_(begin)
        , end_(end)
    { }
    ~MyTask() = default;
    //问题一：如何设计run函数的返回值 可以表示任意的类型
    Any run()   //run方法最终在线程池分配的线程中去执行
    {
        std::cout << "tid:" << std::this_thread::get_id() << "begin" << std::endl;
        //std::this_thread::sleep_for(std::chrono::seconds(1));
        uLong sum = 0;
        for (int i = begin_; i <= end_; i++)
            sum += i;
        std::cout << "tid:" << std::this_thread::get_id() << "end" << std::endl;
        return sum;
    }
private:
    int begin_;
    int end_;
};
int main()
{
    /*
    //测试一
    threadPool pool;
    pool.start();
    std::this_thread::sleep_for(std::chrono::seconds(3));
    */

    /*
    //测试二
    threadPool pool;

    //用户可设置线程池的工作模式
    //pool.setMode(PoolMode::MODE_FIXED);
    
    //开启线程池
    pool.start(3);   //默认值为4
    //问题二：如何设计Result机制？
    //Result res = pool.submitTask(std::make_shared<MyTask>(1, 20000));
    //uLong sum = res.get().cast_<uLong>();    //get返回一个Any类型 怎么转成具体的类型？
    //std::cout << sum << std::endl;
    
    Result res1 = pool.submitTask(std::make_shared<MyTask>(1,100000000));
    Result res2 = pool.submitTask(std::make_shared<MyTask>(100000001, 200000000));
    Result res3 = pool.submitTask(std::make_shared<MyTask>(200000001, 300000000));    
    //有符号整形上限是20亿    无符号整形上限是40亿
    uLong sum1 = res1.get().cast_<uLong>();
    uLong sum2 = res2.get().cast_<uLong>();
    uLong sum3 = res3.get().cast_<uLong>();

    //Master - Slave线程模型
    //Slave线程用来分解任务   然后给各个Slave线程分配任务
    //等待各个Slave线程执行完任务  返回结果
    //Slave线程合并各个任务结果 输出最后的结果 
    std::cout << (sum1 + sum2 + sum3) << std::endl;
    //pool.submitTask(std::make_shared<MyTask>());
    //pool.submitTask(std::make_shared<MyTask>());
    //pool.submitTask(std::make_shared<MyTask>());
    //pool.submitTask(std::make_shared<MyTask>());
    //pool.submitTask(std::make_shared<MyTask>());
    //pool.submitTask(std::make_shared<MyTask>());
    //pool.submitTask(std::make_shared<MyTask>());
    //pool.submitTask(std::make_shared<MyTask>());
    */
    
    /*
        //测试三  CACHED模式测试
    threadPool pool;

    //用户可设置线程池的工作模式
    pool.setMode(PoolMode::MODE_CACHED);

    //开启线程池
    pool.start();   //默认值为4

    //提交12个任务   
    Result res1 = pool.submitTask(std::make_shared<MyTask>(1, 100000000));
    Result res2 = pool.submitTask(std::make_shared<MyTask>(100000001, 200000000));
    Result res3 = pool.submitTask(std::make_shared<MyTask>(200000001, 300000000));
    Result res4 = pool.submitTask(std::make_shared<MyTask>(100000001, 200000000));
    Result res5 = pool.submitTask(std::make_shared<MyTask>(200000001, 300000000));
    Result res6 = pool.submitTask(std::make_shared<MyTask>(200000001, 300000000));
    pool.submitTask(std::make_shared<MyTask>(200000001, 300000000));
    pool.submitTask(std::make_shared<MyTask>(200000001, 300000000));
    pool.submitTask(std::make_shared<MyTask>(200000001, 300000000));
    pool.submitTask(std::make_shared<MyTask>(200000001, 300000000));
    pool.submitTask(std::make_shared<MyTask>(200000001, 300000000));
    pool.submitTask(std::make_shared<MyTask>(200000001, 300000000));
    */




    //测试四  线程池析构测试
    /*
    threadPool pool;
    //开启线程池
    pool.start();   //默认值为4
    Result res1 = pool.submitTask(std::make_shared<MyTask>(1, 100000000));
    std::cout << "main is over" << std::endl;
    ![](DA045B76E50204C17925606403F1E195.png;;;0.03433,0.03645)
    */

    
    {
        threadPool pool;
        pool.setMode(PoolMode::MODE_CACHED);
        pool.start(4);
        //Result res1 = pool.submitTask(std::make_shared<MyTask>(1, 100000000));
        pool.submitTask(std::make_shared<MyTask>(1, 100000000));
        pool.submitTask(std::make_shared<MyTask>(1, 100000000));
        pool.submitTask(std::make_shared<MyTask>(1, 100000000));
        pool.submitTask(std::make_shared<MyTask>(1, 100000000));
        pool.submitTask(std::make_shared<MyTask>(1, 100000000));
        pool.submitTask(std::make_shared<MyTask>(1, 100000000));
        pool.submitTask(std::make_shared<MyTask>(1, 100000000));
        pool.submitTask(std::make_shared<MyTask>(1, 100000000));
        pool.submitTask(std::make_shared<MyTask>(1, 100000000));
        //uLong sum1 = res1.get().cast_<uLong>();
        //std::cout << sum1 << std::endl;
    }
    std::cout << "main is over" << std::endl;
    //getchar();
    //也有可能会正常运行 所有的线程都可以正常回收
    // ![](5810E697EA7EF2B18F3176464DB77989.png;;;0.02276,0.02550)
    //少回收一个线程  【执行任务的线程没有回收掉】
    //![](B2AF9807063F44DF0F7EA10FA22FB6AE.png;;;0.02917,0.02919)



    //getchar();
    return 0;
}