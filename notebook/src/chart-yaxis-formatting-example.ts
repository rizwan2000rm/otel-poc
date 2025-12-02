/**
 * Example: How to use formatNumber utility for ECharts Y-axis formatting
 * 
 * This demonstrates how to format Y-axis values (e.g., 18,000 -> 18K)
 * for throughput/RPM charts as discussed in the Slack thread.
 */

import { formatNumber } from "./utils";

/**
 * Example ECharts option configuration with formatted Y-axis labels
 * Use this pattern for throughput/RPM charts with adaptive alerts
 */
export const exampleEChartsOptionWithFormattedYAxis = {
  yAxis: {
    type: "value",
    show: true,
    // Format Y-axis labels: 18000 -> "18K"
    axisLabel: {
      formatter: (value: number) => formatNumber(value),
    },
    // Example: If you have adaptive alert markArea that affects max value
    // The formatter will automatically handle large values
  },
  // ... rest of chart configuration
};

/**
 * Example for multiple Y-axes (if needed)
 */
export const exampleMultipleYAxes = {
  yAxis: [
    {
      type: "value",
      position: "left",
      axisLabel: {
        formatter: (value: number) => formatNumber(value),
      },
    },
    {
      type: "value",
      position: "right",
      axisLabel: {
        formatter: (value: number) => formatNumber(value),
      },
    },
  ],
};

/**
 * Example usage in a React component with ECharts
 * 
 * import ReactECharts from "echarts-for-react";
 * import { formatNumber } from "./utils";
 * 
 * const ThroughputChart = ({ data }) => {
 *   const option = {
 *     yAxis: {
 *       type: "value",
 *       axisLabel: {
 *         formatter: (value: number) => formatNumber(value),
 *       },
 *     },
 *     series: [{
 *       data: data,
 *       type: "line",
 *     }],
 *   };
 * 
 *   return <ReactECharts option={option} />;
 * };
 */
