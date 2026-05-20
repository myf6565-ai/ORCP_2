package com.example.realtime.admin.service;

import com.example.realtime.common.exception.BizException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.core.io.FileSystemResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.HttpComponentsClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.client.RestTemplate;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Flink REST API 的轻量客户端。
 *
 * <p>覆盖 admin-service 统一作业管理所需的最小动作集：</p>
 * <ul>
 *   <li>{@link #listJobs()}：查询集群作业列表（容错）。</li>
 *   <li>{@link #listJobsOverview()}：查询作业概览（含状态、启动时间）。</li>
 *   <li>{@link #uploadJar(File)}：上传 jar 到 Flink，得到 jarId。</li>
 *   <li>{@link #runJar(String, String, String, Integer)}：按 jarId 提交作业。</li>
 *   <li>{@link #stopJob(String, String)}：触发 savepoint 并停止作业。</li>
 *   <li>{@link #cancelJob(String)}：直接 cancel 作业（不出 savepoint）。</li>
 * </ul>
 *
 * <p>设计上把 Flink REST 不可达的「list 类」请求做了软降级（返回 warning），
 * 而「写类」操作（upload / run / stop / cancel）失败会抛 {@link BizException}，
 * 由全局异常处理器返回标准错误码，便于前端定位问题。</p>
 */
@Service
public class FlinkJobService {

    private static final Logger log = LoggerFactory.getLogger(FlinkJobService.class);

    private final RestTemplate restTemplate;
    private final ObjectMapper objectMapper;

    /** Flink REST 地址，默认 http://127.0.0.1:8081。 */
    @Value("${flink.rest-url:http://127.0.0.1:8081}")
    private String flinkRestUrl;

    public FlinkJobService(RestTemplateBuilder builder, ObjectMapper objectMapper) {
        // 设置较短的连接 / 读取超时，避免 Flink 集群不可用时拖慢 admin 接口；
        // 显式使用 HttpComponentsClientHttpRequestFactory 以支持 PATCH 方法（取消作业用）
        this.restTemplate = builder
                .requestFactory(HttpComponentsClientHttpRequestFactory.class)
                .setConnectTimeout(Duration.ofSeconds(2))
                .setReadTimeout(Duration.ofSeconds(15))
                .build();
        this.objectMapper = objectMapper;
    }

    /**
     * 查询 Flink 集群当前 job 列表（仅 jid + status）。
     *
     * <p>当 Flink 不可达时返回空列表与 warning，避免接口直接抛错。</p>
     */
    public Map<String, Object> listJobs() {
        Map<String, Object> result = new HashMap<String, Object>();
        result.put("flinkRestUrl", flinkRestUrl);
        try {
            String body = restTemplate.getForObject(flinkRestUrl + "/jobs", String.class);
            if (body == null) {
                result.put("jobs", new ArrayList<Object>());
                result.put("warning", "Flink REST API 返回为空");
                return result;
            }
            Map<?, ?> parsed = objectMapper.readValue(body, Map.class);
            Object jobs = parsed.get("jobs");
            result.put("jobs", jobs == null ? new ArrayList<Object>() : jobs);
            return result;
        } catch (Exception ex) {
            log.warn("Flink REST API 不可达：{}", ex.toString());
            result.put("jobs", new ArrayList<Object>());
            result.put("warning", "Flink REST API 不可达：" + ex.getMessage());
            return result;
        }
    }

    /**
     * 查询 Flink 作业概览。返回结果形如：
     * <pre>{@code { "jobs": [ { "jid": ..., "name": ..., "state": ..., "start-time": ... } ] }}</pre>
     *
     * <p>该接口返回的 {@code name} 与作业提交时的 Flink 作业名一致，
     * 是 admin-service 统一管理视图的关键关联键。</p>
     */
    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> listJobsOverview() {
        try {
            String body = restTemplate.getForObject(flinkRestUrl + "/jobs/overview", String.class);
            if (body == null) {
                return new ArrayList<Map<String, Object>>();
            }
            Map<String, Object> parsed = objectMapper.readValue(body, Map.class);
            Object jobs = parsed.get("jobs");
            if (jobs instanceof List) {
                return (List<Map<String, Object>>) jobs;
            }
            return new ArrayList<Map<String, Object>>();
        } catch (Exception ex) {
            log.warn("Flink /jobs/overview 不可达：{}", ex.toString());
            return new ArrayList<Map<String, Object>>();
        }
    }

    /**
     * 上传一个 jar 到 Flink JobManager。
     *
     * <p>等价于：</p>
     * <pre>{@code curl -X POST -H "Expect:" -F "jarfile=@xxx.jar" http://flink/jars/upload}</pre>
     *
     * @param jarFile 应用机本地的 jar 文件
     * @return jarId（形如 {@code xxxxxxxx-...-xxxx_realtime-flink-jobs-1.0.0.jar}）
     */
    @SuppressWarnings("unchecked")
    public String uploadJar(File jarFile) {
        if (jarFile == null || !jarFile.exists() || !jarFile.isFile()) {
            throw new BizException("FLINK_JAR_NOT_FOUND",
                    "jar 文件不存在：" + (jarFile == null ? "null" : jarFile.getAbsolutePath()));
        }
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.MULTIPART_FORM_DATA);

        MultiValueMap<String, Object> body = new LinkedMultiValueMap<String, Object>();
        body.add("jarfile", new FileSystemResource(jarFile));

        HttpEntity<MultiValueMap<String, Object>> requestEntity =
                new HttpEntity<MultiValueMap<String, Object>>(body, headers);
        try {
            ResponseEntity<String> response = restTemplate.exchange(
                    flinkRestUrl + "/jars/upload", HttpMethod.POST, requestEntity, String.class);
            String responseBody = response.getBody();
            if (responseBody == null) {
                throw new BizException("FLINK_UPLOAD_FAILED", "Flink jar 上传响应为空");
            }
            Map<String, Object> parsed = objectMapper.readValue(responseBody, Map.class);
            Object filename = parsed.get("filename");
            if (filename == null) {
                throw new BizException("FLINK_UPLOAD_FAILED", "上传响应缺少 filename：" + responseBody);
            }
            // filename 形如 /tmp/flink-web-xxx/flink-web-upload/<jarId>，仅取最后一段
            String full = filename.toString();
            int idx = full.lastIndexOf('/');
            return idx < 0 ? full : full.substring(idx + 1);
        } catch (BizException ex) {
            throw ex;
        } catch (Exception ex) {
            log.error("上传 jar 到 Flink 失败：{}", ex.toString(), ex);
            throw new BizException("FLINK_UPLOAD_FAILED", "上传 jar 失败：" + ex.getMessage());
        }
    }

    /**
     * 用 Flink REST 提交一个 jar 中的作业。
     *
     * @param jarId        {@link #uploadJar(File)} 返回的 jarId
     * @param entryClass   main class 全限定名
     * @param programArgs  传给 main 的额外参数串（形如 {@code --sql-dir sql/xxx}），可为 null
     * @param parallelism  并行度，0 或 null 表示用集群默认
     * @return 新提交的 Flink jobId
     */
    @SuppressWarnings("unchecked")
    public String runJar(String jarId, String entryClass, String programArgs, Integer parallelism) {
        if (jarId == null || jarId.length() == 0) {
            throw new BizException("FLINK_JAR_ID_EMPTY", "jarId 为空，无法提交作业");
        }
        if (entryClass == null || entryClass.length() == 0) {
            throw new BizException("FLINK_ENTRY_CLASS_EMPTY", "entryClass 为空，无法提交作业");
        }
        Map<String, Object> body = new LinkedHashMap<String, Object>();
        body.put("entryClass", entryClass);
        if (programArgs != null && programArgs.length() > 0) {
            body.put("programArgs", programArgs);
        }
        if (parallelism != null && parallelism > 0) {
            body.put("parallelism", parallelism);
        }
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<Map<String, Object>> entity = new HttpEntity<Map<String, Object>>(body, headers);
        try {
            ResponseEntity<String> response = restTemplate.exchange(
                    flinkRestUrl + "/jars/" + jarId + "/run",
                    HttpMethod.POST, entity, String.class);
            String responseBody = response.getBody();
            if (responseBody == null) {
                throw new BizException("FLINK_RUN_FAILED", "Flink 提交作业响应为空");
            }
            Map<String, Object> parsed = objectMapper.readValue(responseBody, Map.class);
            Object jobId = parsed.get("jobid");
            if (jobId == null) {
                throw new BizException("FLINK_RUN_FAILED", "提交响应缺少 jobid：" + responseBody);
            }
            return jobId.toString();
        } catch (BizException ex) {
            throw ex;
        } catch (Exception ex) {
            log.error("提交 Flink 作业失败 jarId={} entryClass={}：{}",
                    jarId, entryClass, ex.toString(), ex);
            throw new BizException("FLINK_RUN_FAILED", "提交作业失败：" + ex.getMessage());
        }
    }

    /**
     * 停止 Flink 作业（触发 savepoint 后退出）。
     *
     * <p>调用 {@code POST /jobs/{jobId}/stop}，请求体可指定 {@code targetDirectory}
     * 与 {@code drain}。</p>
     *
     * @param jobId        Flink jobId
     * @param savepointDir savepoint 输出目录；为空时使用集群默认
     * @return Flink 返回的 request-id（用于查询 savepoint 触发结果）
     */
    @SuppressWarnings("unchecked")
    public String stopJob(String jobId, String savepointDir) {
        if (jobId == null || jobId.length() == 0) {
            throw new BizException("FLINK_JOB_ID_EMPTY", "jobId 为空，无法停止作业");
        }
        Map<String, Object> body = new LinkedHashMap<String, Object>();
        if (savepointDir != null && savepointDir.length() > 0) {
            body.put("targetDirectory", savepointDir);
        }
        body.put("drain", Boolean.FALSE);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<Map<String, Object>> entity = new HttpEntity<Map<String, Object>>(body, headers);
        try {
            ResponseEntity<String> response = restTemplate.exchange(
                    flinkRestUrl + "/jobs/" + jobId + "/stop",
                    HttpMethod.POST, entity, String.class);
            String responseBody = response.getBody();
            if (responseBody == null) {
                return null;
            }
            Map<String, Object> parsed = objectMapper.readValue(responseBody, Map.class);
            Object requestId = parsed.get("request-id");
            return requestId == null ? null : requestId.toString();
        } catch (Exception ex) {
            log.error("停止 Flink 作业失败 jobId={}：{}", jobId, ex.toString(), ex);
            throw new BizException("FLINK_STOP_FAILED", "停止作业失败：" + ex.getMessage());
        }
    }

    /**
     * 取消 Flink 作业（不触发 savepoint，立即 CANCELED）。
     *
     * <p>对应 {@code PATCH /jobs/{jobId}?mode=cancel}。</p>
     */
    public void cancelJob(String jobId) {
        if (jobId == null || jobId.length() == 0) {
            throw new BizException("FLINK_JOB_ID_EMPTY", "jobId 为空，无法取消作业");
        }
        try {
            HttpHeaders headers = new HttpHeaders();
            HttpEntity<String> entity = new HttpEntity<String>(headers);
            restTemplate.exchange(
                    flinkRestUrl + "/jobs/" + jobId + "?mode=cancel",
                    HttpMethod.PATCH, entity, String.class);
        } catch (Exception ex) {
            log.error("取消 Flink 作业失败 jobId={}：{}", jobId, ex.toString(), ex);
            throw new BizException("FLINK_CANCEL_FAILED", "取消作业失败：" + ex.getMessage());
        }
    }

    /** 暴露 Flink REST 地址，便于运行时视图返回展示。 */
    public String getFlinkRestUrl() {
        return flinkRestUrl;
    }
}
