package com.sr.cf.threads;

import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutorService;

import static java.util.concurrent.Executors.newFixedThreadPool;

/**
 * @author prince.peng
 * @describe 线程池创建公共实现类，用于异步线程处理任务
 * @createDate 2019-07-22
 */
@Service
@Slf4j
public class ThreadPoolService {
    private static final int THREADS_MAX_DEFAULT=200;
    private int defaultThreadsMax;
    /**
     * 创建一个线程池，默认最大线程数为200
     * 通过传递配置参数设置线程池最大线程数
     */
    private ExecutorService executor;

    public ThreadPoolService(){
        this.defaultThreadsMax = THREADS_MAX_DEFAULT;
        this.init();
    }
    /**
     * 自定义线程池，初始化线程池大小
     * @param threadsMax
     */
    public ThreadPoolService(int threadsMax){
        this.defaultThreadsMax = threadsMax;
        this.init();
    }

    /**
     * 初始化线程池
     */
    public void init(){
        if(this.defaultThreadsMax <=0){
            this.defaultThreadsMax = THREADS_MAX_DEFAULT;
        }
        log.info("开始初始化线程池，最大线程数为：{}",defaultThreadsMax);
        executor = newFixedThreadPool(defaultThreadsMax);
    }

    /**
     * 执行异步线程任务
     * @param command
     */
    public void execute(Runnable command){
        this.executor.execute(command);
    }
}
