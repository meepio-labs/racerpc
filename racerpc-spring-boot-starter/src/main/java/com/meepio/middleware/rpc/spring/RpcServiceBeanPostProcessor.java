package com.meepio.middleware.rpc.spring;

import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;

/**
 * 扫描 @RpcService，注册到 RpcServer 并向 Registry 注册实例。
 */
public class RpcServiceBeanPostProcessor implements BeanPostProcessor, ApplicationContextAware {

    private ApplicationContext ctx;

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.ctx = applicationContext;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        RpcService ann = bean.getClass().getAnnotation(RpcService.class);
        if (ann == null) {
            return bean;
        }
        ctx.getBean(RpcServicePublisher.class).publish(ann, bean);
        return bean;
    }
}
