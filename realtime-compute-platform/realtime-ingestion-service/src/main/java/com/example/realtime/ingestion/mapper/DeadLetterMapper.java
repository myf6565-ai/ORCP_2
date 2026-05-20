package com.example.realtime.ingestion.mapper;

import com.example.realtime.common.model.DeadLetter;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * {@code realtime_dead_letter} 的 MyBatis Mapper。
 *
 * <p>写入路径仍由 {@link com.example.realtime.ingestion.repository.DeadLetterRepository}
 * 通过 JdbcTemplate 执行（追求最小开销 + 显式 SQL），本 Mapper 仅负责查询与状态更新。</p>
 */
@Mapper
public interface DeadLetterMapper {

    List<DeadLetter> queryByStatus(@Param("status") String status,
                                   @Param("limit") int limit,
                                   @Param("offset") int offset);

    List<DeadLetter> queryAll(@Param("limit") int limit,
                              @Param("offset") int offset);

    int updateStatus(@Param("id") long id,
                     @Param("status") String status);
}
