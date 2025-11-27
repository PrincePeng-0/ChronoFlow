package com.sr.cf.queue;

import lombok.Data;
import lombok.Getter;
import lombok.Setter;

import java.io.Serial;
import java.io.Serializable;
import java.util.Arrays;
import java.util.List;

/**
 * @author prince.peng
 * @describe 延时任务散列配置数据传输类
 * @createDate 2019-05-28
 */
@Data
public class DelayHashConfig implements Serializable {
    @Serial
    private static final long serialVersionUID = 865657586877L;
    private static final String ELIMINATE_GRADIENT_DEFAULT="85:1,80:2,75:3,70:4";
    /** 散列配置信息：间隔时间(单位：毫秒) 示例：{"1000","2000","2000","5000" */
    private List<String> hashArray;
    /** 梯度淘汰策略：用于防止队列多次执行失败任务过多而导致队列快速压满，从而导致新任务无法执行
     *     配置规范：队列大小百分比:任务已执行次数  示例：{"80:3","75:2","70:1"}
     */
    private List<String> eliminateGradient;
    /** 累计执行次数
     * -- GETTER --
     *  获取已执行次数
     *
     * @return
     */
    private int executedCount =0;
    /**
     * 构造函数，初始化散列信息,默认梯度淘汰策略
     * @param hashArray
     */
    public DelayHashConfig(List<String> hashArray){
        this.hashArray =hashArray;
        this.eliminateGradient = Arrays.asList(ELIMINATE_GRADIENT_DEFAULT.split(","));
    }
    /**
     * 构造函数，初始化散列信息、初始化梯度淘汰策略
     * @param hashArray
     * @param eliminateGradient
     */
    public DelayHashConfig(List<String> hashArray,List<String> eliminateGradient){
        this.hashArray =hashArray;
        this.eliminateGradient = eliminateGradient;
    }
    /**
     * 任务执行次数累加
     */
    public void executedCounter(){
        ++this.executedCount;
    }

    /**
     * 判断是否需要继续执行任务
     * @return
     */
    public boolean continueExecute(){
        return this.executedCount < this.hashArray.size();
    }

    /**
     * 获取下一次执行间隔毫秒数
     * @return
     */
    public long getIncreasedMills(){
        return Long.parseLong(hashArray.get(executedCount));
    }

}
