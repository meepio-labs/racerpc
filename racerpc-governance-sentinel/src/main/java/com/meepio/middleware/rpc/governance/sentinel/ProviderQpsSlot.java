package com.meepio.middleware.rpc.governance.sentinel;

import com.alibaba.csp.sentinel.Constants;
import com.alibaba.csp.sentinel.context.Context;
import com.alibaba.csp.sentinel.node.DefaultNode;
import com.alibaba.csp.sentinel.slotchain.AbstractLinkedProcessorSlot;
import com.alibaba.csp.sentinel.slotchain.ResourceWrapper;
import com.alibaba.csp.sentinel.slots.block.flow.FlowException;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleChecker;
import com.alibaba.csp.sentinel.spi.Spi;

/** Apply the bound local rule inside Sentinel's statistic slot without replacing JVM-wide flow rules. */
@Spi(order = Constants.ORDER_FLOW_SLOT + 1, isSingleton = false)
public class ProviderQpsSlot extends AbstractLinkedProcessorSlot<DefaultNode> {
    private final FlowRuleChecker checker = new FlowRuleChecker();

    @Override
    public void entry(Context context, ResourceWrapper resource, DefaultNode node, int count,
                      boolean prioritized, Object... args) throws Throwable {
        if (args != null && args.length == 1 && args[0] instanceof SentinelProviderAdmission.Quota) {
            FlowRule rule = ((SentinelProviderAdmission.Quota) args[0]).rule;
            if (!checker.canPassCheck(rule, context, node, count)) {
                throw new FlowException(rule.getLimitApp(), rule);
            }
        }
        fireEntry(context, resource, node, count, prioritized, args);
    }

    @Override
    public void exit(Context context, ResourceWrapper resource, int count, Object... args) {
        fireExit(context, resource, count, args);
    }
}
