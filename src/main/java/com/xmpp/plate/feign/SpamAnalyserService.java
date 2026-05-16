package com.xmpp.plate.feign;


import com.xmpp.plate.dto.SpamAnalyserRequest;
import com.xmpp.plate.dto.SpamAnalyserResponse;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PostMapping;

@FeignClient(name = "spamService", url = "${ms.spam.url}")
public interface SpamAnalyserService {


    @PostMapping("/predict")
    SpamAnalyserResponse predictSpam(SpamAnalyserRequest request);

}
