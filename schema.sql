-- MySQL 8 / MariaDB 10.4+
CREATE DATABASE IF NOT EXISTS course_platform CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE course_platform;

CREATE TABLE users (
  id            INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  name          VARCHAR(100) NOT NULL,
  email         VARCHAR(190) NOT NULL UNIQUE,
  phone         VARCHAR(20)  NOT NULL,
  password_hash VARCHAR(255) NOT NULL,
  sub_expires   DATETIME NULL,              -- access allowed while NOW() < sub_expires
  razorpay_sub_id VARCHAR(64) NULL,
  is_admin      TINYINT(1) NOT NULL DEFAULT 0,
  created_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE plans (
  id               INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  name             VARCHAR(100) NOT NULL,
  price_inr        INT UNSIGNED NOT NULL,          -- display only
  razorpay_plan_id VARCHAR(64) NOT NULL,           -- create in Razorpay dashboard
  total_count      INT UNSIGNED NOT NULL DEFAULT 12, -- billing cycles
  active           TINYINT(1) NOT NULL DEFAULT 1
) ENGINE=InnoDB;

CREATE TABLE courses (
  id          INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  title       VARCHAR(200) NOT NULL,
  description TEXT NULL,
  active      TINYINT(1) NOT NULL DEFAULT 1,
  position    INT NOT NULL DEFAULT 0
) ENGINE=InnoDB;

CREATE TABLE lectures (
  id         INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  course_id  INT UNSIGNED NOT NULL,
  title      VARCHAR(255) NOT NULL,
  channel_id BIGINT NOT NULL,                -- e.g. -1001234567890
  message_id BIGINT NOT NULL,
  duration   INT UNSIGNED NOT NULL DEFAULT 0, -- seconds
  position   INT NOT NULL DEFAULT 0,
  is_free    TINYINT(1) NOT NULL DEFAULT 0,   -- free demo lecture
  FOREIGN KEY (course_id) REFERENCES courses(id) ON DELETE CASCADE,
  INDEX (course_id, position)
) ENGINE=InnoDB;

CREATE TABLE devices (
  id          INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  user_id     INT UNSIGNED NOT NULL,
  device_hash CHAR(64) NOT NULL,
  label       VARCHAR(190) NULL,
  last_seen   TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY uq_user_dev (user_id, device_hash),
  FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE payments (
  id          INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  user_id     INT UNSIGNED NULL,
  rzp_event   VARCHAR(64) NOT NULL,
  rzp_sub_id  VARCHAR(64) NULL,
  rzp_payment_id VARCHAR(64) NULL,
  amount_paise INT UNSIGNED NULL,
  raw         JSON NULL,
  created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  UNIQUE KEY uq_event_payment (rzp_event, rzp_payment_id)
) ENGINE=InnoDB;

-- Sample data (edit razorpay_plan_id after creating a plan in Razorpay)
INSERT INTO plans (name, price_inr, razorpay_plan_id, total_count) VALUES
  ('Monthly', 199, 'plan_REPLACE_ME', 12);
INSERT INTO courses (title, description, position) VALUES
  ('UP GK Complete Course', 'Uttar Pradesh GK - full video course', 1);
