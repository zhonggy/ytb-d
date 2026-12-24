import { render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";
import { TaskTable } from "./TaskTable";
import { useAppStore } from "../stores/appStore";

describe("TaskTable", () => {
  beforeEach(() => {
    useAppStore.setState({ tasks: {}, queuePaused: false });
  });

  it("shows an empty state", () => {
    render(<TaskTable />);
    expect(screen.getByText("下载任务会显示在这里")).toBeInTheDocument();
  });

  it("renders task progress", () => {
    useAppStore.setState({
      tasks: {
        demo: {
          id: "demo",
          url: "https://youtu.be/demo",
          title: "示例视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "downloading",
          progress: 42.5,
          speed: "2.1 MiB/s",
          createdAt: "2026-08-26T00:00:00Z",
        },
      },
    });
    render(<TaskTable />);
    expect(screen.getByText("示例视频")).toBeInTheDocument();
    expect(screen.getByText("42.5%")).toBeInTheDocument();
    expect(screen.getByText("2.1 MiB/s")).toBeInTheDocument();
    expect(screen.getByText("正在处理 1 个下载任务")).toBeInTheDocument();
  });

  it("keeps task order by creation time regardless of status", () => {
    useAppStore.setState({
      tasks: {
        downloading: {
          id: "downloading",
          url: "https://youtu.be/downloading",
          title: "下载中的视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "downloading",
          progress: 10,
          createdAt: "2026-08-26T00:00:00Z",
        },
        queued: {
          id: "queued",
          url: "https://youtu.be/queued",
          title: "排队中的视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "queued",
          progress: 0,
          createdAt: "2026-08-26T00:00:02Z",
        },
        completed: {
          id: "completed",
          url: "https://youtu.be/completed",
          title: "已完成的视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "completed",
          progress: 100,
          createdAt: "2026-08-26T00:00:03Z",
        },
      },
    });

    render(<TaskTable />);
    const titles = screen.getAllByRole("article").map((row) => row.querySelector("strong")?.textContent);
    expect(titles).toEqual(["下载中的视频", "排队中的视频", "已完成的视频"]);
  });

  it("shows conflict actions when a same-name file exists", () => {
    useAppStore.setState({
      tasks: {
        conflict: {
          id: "conflict",
          url: "https://youtu.be/conflict",
          title: "同名视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "conflict",
          progress: 0,
          conflictPath: "C:\\Downloads\\同名视频 [abc].mp4",
          createdAt: "2026-08-26T00:00:00Z",
        },
      },
    });

    render(<TaskTable />);
    expect(screen.getByText(/已存在同名文件/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "下载" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "跳过" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "全部跳过" })).toBeInTheDocument();
  });

  it("keeps failed tasks in their original position", () => {
    useAppStore.setState({
      tasks: {
        failed: {
          id: "failed",
          url: "https://youtu.be/failed",
          title: "失败的视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "failed",
          progress: 0,
          error: "下载失败",
          createdAt: "2026-08-26T00:00:00Z",
        },
        queued: {
          id: "queued",
          url: "https://youtu.be/queued",
          title: "排队中的视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "queued",
          progress: 0,
          createdAt: "2026-08-26T00:00:01Z",
        },
        completed: {
          id: "completed",
          url: "https://youtu.be/completed",
          title: "已完成的视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "completed",
          progress: 100,
          createdAt: "2026-08-26T00:00:02Z",
        },
      },
    });

    render(<TaskTable />);
    const titles = screen.getAllByRole("article").map((row) => row.querySelector("strong")?.textContent);
    expect(titles).toEqual(["失败的视频", "排队中的视频", "已完成的视频"]);
  });

  it("shows an open-directory action for completed downloads", () => {
    useAppStore.setState({
      tasks: {
        complete: {
          id: "complete",
          url: "https://youtu.be/complete",
          title: "已完成视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "completed",
          progress: 100,
          createdAt: "2026-08-26T00:00:00Z",
        },
      },
    });

    render(<TaskTable />);
    expect(screen.getByRole("button", { name: "打开目录" })).toBeInTheDocument();
    expect(screen.queryByRole("status")).not.toBeInTheDocument();
  });

  it("shows paused status for queued tasks when the queue is paused", () => {
    useAppStore.setState({
      queuePaused: true,
      tasks: {
        queued: {
          id: "queued",
          url: "https://youtu.be/queued",
          title: "暂停中的视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "queued",
          progress: 0,
          createdAt: "2026-08-26T00:00:00Z",
        },
      },
    });

    render(<TaskTable />);
    expect(screen.getByText("已暂停")).toBeTruthy();
  });

  it("offers a retry-all-failed button when there are failed tasks", () => {
    useAppStore.setState({
      tasks: {
        failed: {
          id: "failed",
          url: "https://youtu.be/failed",
          title: "失败的视频",
          outputDir: "C:\\Downloads",
          formatId: "best",
          status: "failed",
          progress: 0,
          error: "下载失败",
          createdAt: "2026-08-26T00:00:00Z",
        },
      },
    });

    render(<TaskTable />);
    expect(screen.getByText(/重新下载失败任务/)).toBeInTheDocument();
  });
});
