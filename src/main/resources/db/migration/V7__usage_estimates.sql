-- token 估算：上游没返回 usage 时账单里的 token 数是估算的，记下是怎么估的（分词器和校准系数），
-- 之后改了系数，旧账单当时怎么算的还能查到。
-- 影子估算：上游返回了真实 usage 时也按同样的方法估一遍（抽样），和真实值对比就是估算误差。
-- output_chunks：旧的估算方式（按 chunk 数），留着做对比
ALTER TABLE usage_logs
    ADD COLUMN estimator VARCHAR(48) NULL COMMENT '估算方式，如 o200k_base*1.00/1.00' AFTER usage_estimated,
    ADD COLUMN est_prompt_tokens INT NULL COMMENT '影子估算的输入 token' AFTER estimator,
    ADD COLUMN est_completion_tokens INT NULL COMMENT '影子估算的输出 token' AFTER est_prompt_tokens,
    ADD COLUMN output_chunks INT NULL COMMENT '流式响应里带输出的 chunk 数' AFTER est_completion_tokens;
