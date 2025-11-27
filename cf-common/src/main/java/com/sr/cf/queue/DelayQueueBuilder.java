package com.sr.cf.queue;

import lombok.Data;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * @author prince.peng
 * @describe 延时队列创建实现类，用于延时任务调度
 * @createDate 2019-05-28
 */
@Data
public class DelayQueueBuilder<T> implements Delayed {
    private static final AtomicLong ATOMIC = new AtomicLong(0);
    /** 结束时间 */
    private final Long endTime;
    private final Long count;
    private T params;
    private DelayHashConfig delayHashConfig;
    private String messageId;

    public DelayQueueBuilder(Long endTime,T params,DelayHashConfig delayHashConfig,String messageId){
        this.endTime = endTime;
        this.count =ATOMIC.getAndIncrement();
        this.params =params;
        this.delayHashConfig =delayHashConfig;
        this.messageId =messageId;
    }

    /**
     * 任务是否到期判断：负数：到期  非负数：没到期
     * @param unit
     * @return
     */
    @Override
    public long getDelay(TimeUnit unit) {
        return unit.convert(this.endTime - System.currentTimeMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public int compareTo(Delayed o) {
        if (this == o) {
            return 0;
        }
        if (o==null) {
            return -1;
        }
        if(o instanceof DelayQueueBuilder){
            DelayQueueBuilder delayQueueBuilder = (DelayQueueBuilder) o;
            long diff = endTime - delayQueueBuilder.endTime;
            if (diff < 0) {
                return -1;
            } else if (diff > 0) {
                return 1;
            } else if (count < delayQueueBuilder.count) {
                return -1;
            } else {
                return 1;
            }
        }
        long diff = this.getDelay(TimeUnit.MILLISECONDS) - o.getDelay(TimeUnit.MILLISECONDS);
        return diff<0?-1:(diff==0?0:1);
    }

}
