package com.sr.cf.queue;

import com.sr.cf.constant.MonitorConstant;
import com.sr.cf.threads.ThreadPoolService;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.concurrent.DelayQueue;

/**
 * @author prince.peng
 * @describe 延时队列管理类，用于后台守护线程不断的执行检测工作
 * @createDate 2019-05-28
 */
@Slf4j
public abstract class AbstractDelayQueueManager<T> {
    /** 创建一个最初为空的新 DelayQueue  */
    private DelayQueue<DelayQueueBuilder> delayQueue = new DelayQueue<>();
    /** 创建守护线程  */
    private Thread daemonThread;
    private int queueSizeMax = 100000;
    /** 初始化线程池 */
    @Autowired
    private ThreadPoolService threadPoolService;

    /**
     * 构造函数，初始化消息队列，设定队列最大任务数
     * @param queueSizeMax
     */
    public AbstractDelayQueueManager(int queueSizeMax,int threadsMax){
        this.queueSizeMax = queueSizeMax;
        this.threadPoolService = new ThreadPoolService(threadsMax);
        this.init();
    }
    /**
     * 构造函数，初始化消息队列，设定队列最大任务数为默认值
     * @param
     */
    public AbstractDelayQueueManager(){
        this.init();
    }
    /**
     * 初始化守护线程
     */
    public void init() {
        daemonThread = new Thread(() -> execute());
        daemonThread.setDaemon(true);
        daemonThread.setName("Delay Queue Daemon Thread");
        daemonThread.start();
    }

    /**
     * 获取队列中的任务，并执行任务
     */
    private void execute() {
        while (true) {
            //从延迟队列中取值,如果没有对象过期则队列一直等待
            int executeTimes = 0;
            try {
                DelayQueueBuilder delayedTask = delayQueue.take();
                if (delayedTask != null) {
                    executeTimes =delayedTask.getDelayHashConfig().getExecutedCount();
                    //将执行的任务放入线程池，同一个时刻可能有多个任务要执行
                    threadPoolService.execute(() -> {
                        MDC.put(MonitorConstant.LOG_ID_KEY,delayedTask.getMessageId());
                        //执行任务
                        AbstractDelayQueueManager.this.executeTask(delayedTask.getParams(), delayedTask.getDelayHashConfig());
                    });
                }
            } catch (Exception e) {
                log.error("第{}次执行任务失败：",executeTimes,e);
                break;
            }
        }
    }


    /**
     * 添加任务到延时队列。
     * @param time
     * @param params
     * @param delayHashConfig
     */
    public boolean put(long time, T params,DelayHashConfig delayHashConfig,String messageId) {
        //创建一个任务
        DelayQueueBuilder task = new DelayQueueBuilder(time,params,delayHashConfig,messageId);
        if(taskFilter(task)){
            //将任务放在延迟的队列中
            delayQueue.put(task);
            return true;
        }
        return false;
    }

    /**
     * 从队列中移除任务
     * @param task
     */
    public boolean removeTask(DelayQueueBuilder task){
        return delayQueue.remove(task);
    }

    /**
     * 虚函数，需要执行的任务接口
     * @param params
     * @param delayHashConfig
     */
    protected abstract void executeTask(Object params, DelayHashConfig delayHashConfig);

    /**
     * 消息队列任务加入任务前筛选
     * @param task
     * @return
     */
    private boolean taskFilter(DelayQueueBuilder task){
        log.info("当前队列任务总数为：{},队列任务限制最大值：{}",delayQueue.size(),queueSizeMax);
        //当前队列大小超设定队列最大值：放弃需要入队列的任务并告警
        if(delayQueue.size() >= this.queueSizeMax){
            log.info("当前延时消息队列已满，丢弃任务[ {} ]",task.getParams());
            return false;
        }
        int i;
        //梯度淘汰策略，根据配置的梯度淘汰信息，丢弃指定任务，最大程度确保队列优先执行新任务
        for(i=0;i<task.getDelayHashConfig().getEliminateGradient().size();i++){
            String[] gradient = task.getDelayHashConfig().getEliminateGradient().get(i).split(":");
            int percent = Integer.parseInt(gradient[0]);
            int executedCount = Integer.parseInt(gradient[1]);
            //当前队列大小超设定队列最大值的指定百分比,放弃已经执行指定次以上的任务并告警
            if(delayQueue.size() > (this.queueSizeMax * percent/100)){
                if(task.getDelayHashConfig().getExecutedCount() >executedCount){
                    log.info("当前延时消息队列超过{}%，当前任务已执行{}次，丢弃任务[ {} ]",percent,task.getDelayHashConfig().getExecutedCount(),task.getParams());
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * 获取当前队列大小
     * @return
     */
    public int getQueueSize(){
        return delayQueue.size();
    }
}
