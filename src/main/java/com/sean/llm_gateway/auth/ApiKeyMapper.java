package com.sean.llm_gateway.auth;

import org.apache.ibatis.annotations.Mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;

/** 继承 BaseMapper 就自带了按 id 增删改查、按条件查询等方法，不用手写 SQL。 */
@Mapper
public interface ApiKeyMapper extends BaseMapper<ApiKeyEntity> {
}
