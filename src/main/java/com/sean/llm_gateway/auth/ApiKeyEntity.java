package com.sean.llm_gateway.auth;

import java.time.LocalDateTime;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

import lombok.Data;

/** api_keys 表的一行。字段名的驼峰和下划线由 MyBatis-Plus 自动转换。 */
@Data
@TableName("api_keys")
public class ApiKeyEntity {

    public static final String ACTIVE = "ACTIVE";
    public static final String DISABLED = "DISABLED";

    @TableId(type = IdType.AUTO)
    private Long id;
    private String name;
    private String keyHash;
    private String keyPrefix;
    private String status;
    private LocalDateTime createdAt;
    private LocalDateTime expiresAt;
    /** 每分钟最多请求数，null 不限 */
    /** Redis 不可用时的限流策略（FAIL_OPEN / LOCAL_FALLBACK / FAIL_CLOSED），null 用全局默认 */
    private String degradationMode;
    private Integer rpmLimit;
    /** 每分钟最多 token 数，null 不限 */
    private Integer tpmLimit;
    /** 余额（百万分之一美元），null 表示这个 key 不计费 */
    private Long balanceMicros;
}
