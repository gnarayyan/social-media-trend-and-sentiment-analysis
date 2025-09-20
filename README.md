# Real-time Social Media Trend and Sentiment Analysis

### **Project Plan: Real-time Social Media Trend and Sentiment Analysis**

* **Project Goal:** To design, build, and deploy an end-to-end big data pipeline that ingests live Twitter data, performs real-time sentiment analysis and trend detection, and visualizes the results on a dynamic dashboard.

* **Topic Focus:** To make the project manageable and insightful, we will focus on tweets related to a specific, high-volume topic, for example, **"AI advancements"** (tracking keywords like #AI, #OpenAI, #LLM, #GenerativeAI).

* **Core Technologies:**
    * **Data Source:** Twitter API v2
    * **Data Ingestion:** Apache Kafka
    * **Stream Processing:** Apache Spark Streaming
    * **Data Storage:** Elasticsearch
    * **Visualization:** Kibana
    * **Language:** Python (with PySpark)
    * **Environment:** A cloud VM (e.g., AWS EC2 t3.medium or GCP e2-medium) is recommended to avoid local setup complexities.

---

### **Architectural Overview**


The architecture will follow a standard Lambda-like pattern for streaming data:
**Twitter API → Kafka Producer (Python Script) → Kafka Cluster → Spark Streaming Consumer → Sentiment Analysis & Trend Aggregation → Elasticsearch → Kibana Dashboard**

---

### **Phase 1: Foundation and Environment Setup (Weeks 1-3)**

This phase is critical for defining the project scope and preparing your technical environment.

**Week 1: Project Scoping & Literature Review (Sept 22 - Sept 28, 2025)**
* **Primary Focus:** Formalize project objectives and understand the state-of-the-art.
* **Key Tasks:**
    1.  Define the precise research questions. E.g., "What is the public sentiment towards new AI model releases in real-time?" or "Can we detect coordinated hashtag campaigns as they emerge?"
    2.  Finalize the keywords and hashtags to be tracked.
    3.  Conduct a literature review on existing sentiment analysis techniques for social media and real-time trend detection algorithms (e.g., Lossy Counting, Space-Saving).
    4.  Apply for a Twitter Developer Account and get your API keys and tokens.
* **Deliverable:** A 2-page project proposal document outlining the problem statement, objectives, chosen technologies, and a timeline.

**Week 2: Technical Environment Setup (Sept 29 - Oct 5, 2025)**
* **Primary Focus:** Provision and configure the necessary software.
* **Key Tasks:**
    1.  Set up your cloud virtual machine or local development environment.
    2.  Install Java, Python, and other system dependencies.
    3.  Download and install Apache Kafka.
    4.  Download and install Apache Spark.
    5.  Download and install Elasticsearch and Kibana.
* **Deliverable:** A fully provisioned environment where all services (Kafka, Spark, Elasticsearch, Kibana) can be started successfully. Document all installation steps.

**Week 3: "Hello, World!" Pipeline (Oct 6 - Oct 12, 2025)**
* **Primary Focus:** Test basic connectivity between all components.
* **Key Tasks:**
    1.  Start the Zookeeper and Kafka broker services.
    2.  Create a Kafka topic (e.g., `twitter-stream`).
    3.  Write a simple Kafka console producer and consumer to send and receive test messages.
    4.  Write a basic PySpark script that connects to your Kafka topic and prints messages to the console.
* **Deliverable:** A functioning "smoke test" pipeline. You can manually send a message via the Kafka console producer and see it appear in your Spark Streaming console output.

---

### **Phase 2: Data Ingestion and Processing (Weeks 4-7)**

This phase focuses on building the core data flow and analytical logic.

**Week 4: Twitter Data Ingestion (Oct 13 - Oct 19, 2025)**
* **Primary Focus:** Stream live data from Twitter into Kafka.
* **Key Tasks:**
    1.  Write a Python script using the `tweepy` library to connect to the Twitter API v2 filtered stream endpoint.
    2.  Configure the stream to filter tweets based on your chosen keywords.
    3.  In the same script, implement a Kafka producer that takes each incoming tweet (as a JSON object) and sends it to your `twitter-stream` Kafka topic.
* **Deliverable:** A Python script that continuously fetches live tweets and publishes them to Kafka. You should be able to see a live flow of tweet data using a Kafka console consumer.

**Weeks 5-6: Sentiment Analysis & Data Enrichment (Oct 20 - Nov 2, 2025)**
* **Primary Focus:** Process the tweet stream in Spark and perform sentiment analysis.
* **Key Tasks:**
    1.  Enhance your PySpark script to consume data from the `twitter-stream` topic.
    2.  Parse the incoming JSON tweet data to extract key fields: text, timestamp, user location (if available), and hashtags.
    3.  Integrate a Python sentiment analysis library (e.g., **NLTK's VADER** or **TextBlob**) into your Spark job. VADER is often recommended for social media text.
    4.  For each tweet, calculate a sentiment score (e.g., positive, negative, neutral) and add it as a new field to your data structure.
    5.  Perform basic data cleaning on the tweet text (remove URLs, special characters).
* **Deliverable:** A Spark Streaming application that reads tweets, cleans them, enriches them with a sentiment score, and prints the structured result to the console.

**Week 7: Trend Detection Logic (Nov 3 - Nov 9, 2025)**
* **Primary Focus:** Implement hashtag and keyword trend detection.
* **Key Tasks:**
    1.  Modify your Spark job to use windowed operations (e.g., `window()`, `countByWindow()`).
    2.  Extract all hashtags from each tweet.
    3.  Calculate the frequency of each hashtag over a sliding window (e.g., every 10 minutes, calculated every 30 seconds).
    4.  Identify the top N (e.g., Top 10) trending hashtags in each window.
* **Deliverable:** The Spark job now calculates and outputs both individual tweet sentiment and the top trending hashtags for each time window.

---

### **Phase 3: Storage, Visualization, and Finalization (Weeks 8-13)**

This phase is about persisting the results and making them accessible and understandable.

**Weeks 8-9: Storing Processed Data (Nov 10 - Nov 23, 2025)**
* **Primary Focus:** Send the processed data from Spark to Elasticsearch.
* **Key Tasks:**
    1.  Configure the Spark-Elasticsearch connector.
    2.  Modify your Spark Streaming job to write the output (both the sentiment-enriched tweets and the trending hashtag counts) to two separate Elasticsearch indices.
    3.  Create an index for individual tweets (`tweets-with-sentiment`) and another for trend data (`trending-hashtags`).
    4.  Ensure data is being written correctly by querying the indices directly.
* **Deliverable:** Data from your Spark job is now being persistently stored in Elasticsearch in near real-time.

**Weeks 10-11: Dashboard Creation in Kibana (Nov 24 - Dec 7, 2025)**
* **Primary Focus:** Build a comprehensive visualization dashboard.
* **Key Tasks:**
    1.  Connect Kibana to your Elasticsearch indices.
    2.  Create several visualizations:
        * A pie chart showing the real-time distribution of sentiment (Positive, Negative, Neutral).
        * A data table or bar chart showing the Top 10 trending hashtags.
        * A timeline graph showing sentiment over time.
        * A tag cloud for popular keywords or hashtags.
        * (Optional) A map visualization if you are capturing and parsing location data.
    3.  Combine all visualizations into a single, auto-refreshing dashboard.
* **Deliverable:** A live, interactive Kibana dashboard providing insights into your chosen topic.

**Week 12: Testing, Optimization & Documentation (Dec 8 - Dec 14, 2025)**
* **Primary Focus:** Ensure system stability and document the project.
* **Key Tasks:**
    1.  Run the entire pipeline for an extended period to test for stability and memory leaks.
    2.  Review Spark UI to identify any performance bottlenecks.
    3.  Write comprehensive documentation: a `README.md` with setup instructions, comments in your code, and a final project report.
    4.  Prepare your presentation slides.
* **Deliverable:** A stable, well-documented project and a complete draft of your final report.

**Week 13: Final Report & Presentation (Dec 15 - Dec 21, 2025)**
* **Primary Focus:** Finalize and submit the project.
* **Key Tasks:**
    1.  Finalize the project report, including your architecture, methodology, findings, and challenges.
    2.  Record a video demonstration of the live dashboard.
    3.  Practice your project presentation.
    4.  Submit all required materials.
* **Deliverable:** Final project submission.
