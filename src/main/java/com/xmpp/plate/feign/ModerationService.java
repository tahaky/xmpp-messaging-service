package com.xmpp.plate.feign;

import com.xmpp.plate.dto.UserStatusResponse;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;

@FeignClient(name = "moderationService", url = "${ms.moderation.url}/moderation")
public interface ModerationService {

    @GetMapping("/users/{userId}/status")
    UserStatusResponse getUserStatus(@PathVariable("userId") String userId);
}
