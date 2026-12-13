package com.sean.llm_gateway.admin;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

/**
 * 管理后台页面（static/console/index.html）。页面本身不含数据、不受口令保护；
 * 它调用的 /admin/* 接口都要带管理口令（AdminTokenFilter）。生产环境应该只在内网开放。
 */
@Controller
public class ConsoleController {

    @GetMapping({"/console", "/console/"})
    public String console() {
        return "forward:/console/index.html";
    }
}
