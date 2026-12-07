FROM grafana/grafana:12.4.16
USER root
ADD assets/business-charts-7.1.0.tar.gz /opt/birds/plugins/volkovlabs-echarts-panel/
RUN test -s /opt/birds/plugins/volkovlabs-echarts-panel/module.js && chmod -R a+rX /opt/birds/plugins
ENV GF_PATHS_PLUGINS=/opt/birds/plugins GF_PLUGINS_PREINSTALL_DISABLED=true
USER 472
