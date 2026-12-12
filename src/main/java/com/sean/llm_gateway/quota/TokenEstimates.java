package com.sean.llm_gateway.quota;

import java.util.List;
import java.util.Optional;

import com.knuddels.jtokkit.Encodings;
import com.knuddels.jtokkit.api.Encoding;
import com.knuddels.jtokkit.api.EncodingRegistry;
import com.sean.llm_gateway.provider.TokenCalibration;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * token 数的两种估算，用在不同的时候：
 *
 * 准入时（请求还没发出去）：只要一个预扣用的大概值，结束后会用真实 usage 纠正，所以用最便宜的办法——
 * 输入按"4 个字节约 1 个 token"，输出按请求里的 max_tokens。
 *
 * 结算时上游没返回 usage（客户端中途断开、上游被截断）：这个数直接进账单，要尽量准。
 * 以前输出按收到的 chunk 数算，但一个 chunk 不一定是一个 token：同样的文字各家切成的 chunk 数不同，
 * 工具调用的参数可能一个 chunk 就是几十个 token。现在把模型已经输出的文字攒下来，用分词器数，
 * 再按这个模型的校准系数调整（见 {@link TokenCalibration}）。中日韩文字和其它文字分开数、分开乘系数，
 * 因为各家分词器在中文上差别最大。
 */
public final class TokenEstimates {

    private static final EncodingRegistry REGISTRY = Encodings.newLazyEncodingRegistry();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** 攒输出文字的上限：超过的部分按字符数比例外推，避免一个超长回复占太多内存 */
    static final int MAX_BUFFERED_CHARS = 1 << 20;

    /** OpenAI 的计数规则：每条消息额外约 3 个 token（角色和分隔符），回复开头再 3 个 */
    private static final int PER_MESSAGE = 3;
    private static final int REPLY_PRIMING = 3;

    private TokenEstimates() {
    }

    public static int prompt(int requestBytes) {
        return Math.max(1, requestBytes / 4);
    }

    public static int completion(JsonNode request, int defaultCompletionTokens) {
        for (String field : List.of("max_completion_tokens", "max_tokens")) {
            JsonNode value = request.get(field);
            if (value != null && value.isIntegralNumber() && value.asInt() > 0) {
                return value.asInt();
            }
        }
        return defaultCompletionTokens;
    }

    /** 启动时检查配置：分词器名字写错了直接失败 */
    public static void requireTokenizer(String model, String tokenizer) {
        if (encoding(tokenizer).isEmpty()) {
            throw new IllegalStateException("gateway.models." + model + ".tokenizer: unknown tokenizer '" + tokenizer
                    + "' (supported: o200k_base, cl100k_base, p50k_base, r50k_base)");
        }
    }

    private static Optional<Encoding> encoding(String name) {
        return REGISTRY.getEncoding(name);
    }

    /** 一段文字估算成多少 token：中日韩文字和其它文字分开数，各乘各的系数。 */
    public static int text(CharSequence text, TokenCalibration calibration) {
        if (text.isEmpty()) {
            return 0;
        }
        Encoding encoding = encoding(calibration.tokenizer()).orElseThrow();
        double total = 0;
        int runStart = 0;
        boolean runCjk = isCjk(Character.codePointAt(text, 0));
        for (int i = 0; i < text.length(); ) {
            int cp = Character.codePointAt(text, i);
            boolean cjk = isCjk(cp);
            if (cjk != runCjk) {
                total += count(encoding, text, runStart, i, runCjk, calibration);
                runStart = i;
                runCjk = cjk;
            }
            i += Character.charCount(cp);
        }
        total += count(encoding, text, runStart, text.length(), runCjk, calibration);
        return (int) Math.round(total);
    }

    private static double count(Encoding encoding, CharSequence text, int from, int to, boolean cjk,
                                TokenCalibration calibration) {
        int tokens = encoding.countTokensOrdinary(text.subSequence(from, to).toString());
        return tokens * (cjk ? calibration.cjk() : calibration.other());
    }

    /** 汉字、假名、谚文，以及全角标点 */
    static boolean isCjk(int cp) {
        Character.UnicodeScript script = Character.UnicodeScript.of(cp);
        if (script == Character.UnicodeScript.HAN || script == Character.UnicodeScript.HIRAGANA
                || script == Character.UnicodeScript.KATAKANA || script == Character.UnicodeScript.HANGUL) {
            return true;
        }
        Character.UnicodeBlock block = Character.UnicodeBlock.of(cp);
        return block == Character.UnicodeBlock.CJK_SYMBOLS_AND_PUNCTUATION
                || block == Character.UnicodeBlock.HALFWIDTH_AND_FULLWIDTH_FORMS;
    }

    /**
     * 输入估算：每条消息的角色、名字和文字内容，助手消息里的工具调用，以及工具定义（按 JSON 原文数）。
     * 图片之类的非文字内容数不出来，不计入。
     */
    public static int promptTokens(JsonNode request, TokenCalibration calibration) {
        StringBuilder text = new StringBuilder();
        int messages = 0;
        JsonNode list = request.path("messages");
        for (JsonNode message : list) {
            messages++;
            text.append(message.path("role").asString("")).append('\n');
            if (message.hasNonNull("name")) {
                text.append(message.get("name").asString("")).append('\n');
            }
            appendContent(text, message.path("content"));
            for (JsonNode call : message.path("tool_calls")) {
                text.append(call.path("function").path("name").asString(""))
                        .append(call.path("function").path("arguments").asString("")).append('\n');
            }
        }
        if (request.hasNonNull("tools")) {
            text.append(request.get("tools").toString());
        }
        return text(text, calibration) + messages * PER_MESSAGE + REPLY_PRIMING;
    }

    private static void appendContent(StringBuilder text, JsonNode content) {
        if (content.isString()) {
            text.append(content.asString()).append('\n');
        } else if (content.isArray()) {
            for (JsonNode part : content) {
                if (part.has("text")) {
                    text.append(part.get("text").asString("")).append('\n');
                }
            }
        }
    }

    /**
     * 把一个流式 chunk（已经翻译成 OpenAI 格式）里模型输出的文字攒进 out：正文、推理内容、工具名和参数。
     * 只在这个 chunk 确实有输出时调用（和 TTFT 的判断是同一个标准）。out 满了就不再攒，但照样数字符数。
     *
     * @return 这个 chunk 里输出了多少字符
     */
    public static int appendStreamOutput(StringBuilder out, String chunk) {
        try {
            int chars = 0;
            for (JsonNode choice : JSON.readTree(chunk).path("choices")) {
                chars += appendOutput(out, choice.path("delta"));
            }
            return chars;
        } catch (JacksonException e) {
            return 0; // 解析不了的 chunk 不影响转发，只是估算时少数一点
        }
    }

    /** 非流式响应（OpenAI 格式）里模型输出的文字。 */
    public static int appendResponseOutput(StringBuilder out, byte[] response) {
        try {
            int chars = 0;
            for (JsonNode choice : JSON.readTree(response).path("choices")) {
                chars += appendOutput(out, choice.path("message"));
            }
            return chars;
        } catch (JacksonException e) {
            return 0;
        }
    }

    private static int appendOutput(StringBuilder out, JsonNode delta) {
        StringBuilder text = new StringBuilder();
        for (String field : List.of("reasoning_content", "content")) {
            JsonNode value = delta.get(field);
            if (value != null && value.isString()) {
                text.append(value.asString());
            }
        }
        for (JsonNode call : delta.path("tool_calls")) {
            JsonNode function = call.path("function");
            text.append(function.path("name").asString("")).append(function.path("arguments").asString(""));
        }
        int room = MAX_BUFFERED_CHARS - out.length();
        if (room > 0) {
            out.append(text, 0, Math.min(room, text.length()));
        }
        return text.length();
    }

    /**
     * 攒下来的输出文字估算成多少 token。超过缓冲上限被截掉的部分，按"截掉前的平均每字符 token 数"外推。
     *
     * @param totalChars 模型一共输出了多少字符（包括没攒下来的）
     */
    public static int completionTokens(CharSequence buffered, long totalChars, TokenCalibration calibration) {
        int counted = text(buffered, calibration);
        if (totalChars <= buffered.length() || buffered.isEmpty()) {
            return counted;
        }
        return (int) Math.round(counted * (double) totalChars / buffered.length());
    }
}
