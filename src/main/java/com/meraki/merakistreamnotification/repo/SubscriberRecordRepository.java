package com.meraki.merakistreamnotification.repo;

import com.meraki.merakistreamnotification.domain.SubscriberRecord;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SubscriberRecordRepository extends JpaRepository<SubscriberRecord, String> {}
