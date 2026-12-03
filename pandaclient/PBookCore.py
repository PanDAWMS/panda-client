import base64
import copy
import json
import re
import sys
import time

from rich import box
from rich.table import Table

from pandaclient import PsubUtils, localSpecs

from . import Client, PLogger


def is_reqid(id):
    """
    whether an id is a reqID (otherwise jediTaskID)
    """
    return id < 10**7


def _query_task_dicts(self, filters=None, since=None, n_tasks=1000):
    """
    query detailed task info owned by the user from the PanDA server and return a
    merged list of task dicts.

    Filter values are always sent as strings. Values containing '|' are expanded into
    separate equality queries and the results are merged, since the server applies '|'
    patterns as python regex only after truncating to n_tasks, which could drop matches.
    """
    filters = filters or {}
    # expand pipe-separated (OR) values into combinations of single-value equality filters
    combinations = [{}]
    for key, value in filters.items():
        if value is None:
            continue
        values = str(value).split("|")
        combinations = [dict(combo, **{key: v}) for combo in combinations for v in values]
    # query each combination and merge by jediTaskID
    merged = {}
    for combo in combinations:
        status, data = Client.get_tasks_detailed_info_since(since=since, filters=(combo or None), n_tasks=n_tasks, verbose=self.verbose)
        if status != 0 or not isinstance(data, list):
            continue
        for task in data:
            merged[task["jediTaskID"]] = task
    return list(merged.values())


def _get_one_task(self, taskID, verbose=False):
    """
    get one task spec by ID
    """
    data = _query_task_dicts(self, filters={"jediTaskID": taskID})
    if data:
        return localSpecs.LocalTaskSpec(data[0])
    return None


def _get_tasks_from_reqid(self, reqID, verbose=False):
    """
    get a list of task spec by reqID
    """
    data = _query_task_dicts(self, filters={"reqID": reqID})
    if data:
        return [localSpecs.LocalTaskSpec(task) for task in data]
    return None


func_return_value = True


def check_task_owner(func):
    """
    sanity check decorator of user ownership vs the task
    """

    # Wrapper
    def wrapper(self, *args, **kwargs):
        # Make logger
        tmp_log = PLogger.getPandaLogger()
        # initialize
        ret = None
        # check task owner
        try:
            taskid = None
            if args:
                taskid = args[0]
            if taskid is None:
                tmp_log.error("no taskID specified, nothing done")
                return
            # get taskID list (expand reqID to taskIDs if needed)
            if is_reqid(taskid):
                taskspec_list = _get_tasks_from_reqid(self, taskid, self.verbose)
                taskid_list = [t.jeditaskid for t in taskspec_list] if taskspec_list else []
            else:
                taskid_list = [taskid]
        except Exception as e:
            tmp_log.error(f"got {e.__class__.__name__}: {e}")
        else:
            ret = True
            if not taskid_list:
                sys.stdout.write(f"Permission denied: reqID={taskid} is not owned by {self.username} \n")
                ret = False
            else:
                for taskid in taskid_list:
                    args_new = (taskid,) + args[1:]
                    ret = ret and func(self, *args_new, **kwargs)
        global func_return_value
        func_return_value = ret
        return ret

    wrapper.original_func = func
    return wrapper


# core class for bookkeeping
class PBookCore:
    # constructor
    def __init__(self, verbose=False):
        # verbose
        self.verbose = verbose
        self.username = None

    # init
    def init(self, sanity_check=True):
        # check proxy
        if sanity_check:
            PsubUtils.check_proxy(self.verbose, None)
        # username
        username_from_proxy = PsubUtils.extract_voms_proxy_username()
        if username_from_proxy:
            self.username = username_from_proxy
            sys.stdout.write(f"PBook user: {self.username} \n")
        else:
            sys.stderr.write('ERROR : Cannot get user name from proxy or token. Please generate a new one using "generate_credential"\n')
            sys.exit(1)

    # kill
    @check_task_owner
    def kill(self, taskID):

        tmp_log = PLogger.getPandaLogger()
        # kill JEDI task
        tmp_log.info("Sending killTask command ...")
        status, output = Client.killTask(taskID, self.verbose)
        # communication error
        if status != 0:
            tmp_log.error(output)
            tmp_log.error(f"Failed to kill jediTaskID={taskID}")
            return False
        tmp_status, tmp_message = output
        if not tmp_status:
            tmp_log.error(tmp_message)
            tmp_log.error(f"Failed to kill jediTaskID={taskID}")
            return False
        tmp_log.info(tmp_message)

        tmp_log.info(f"Done, jediTaskID={taskID} will be killed within the next 30 min")
        return True

    # finish
    @check_task_owner
    def finish(self, taskID, soft=False):

        tmp_log = PLogger.getPandaLogger()
        # finish JEDI task
        tmp_log.info("Sending finishTask command ...")
        status, output = Client.finishTask(taskID, soft, self.verbose)
        # communication error
        if status != 0:
            tmp_log.error(output)
            tmp_log.error(f"Failed to finish jediTaskID={taskID}")
            return False
        tmp_status, tmp_message = output
        if not tmp_status:
            tmp_log.error(tmp_message)
            tmp_log.error(f"Failed to finish jediTaskID={taskID}")
            return False
        tmp_log.info(tmp_message)

        tmp_log.info(f"Done, jediTaskID={taskID} will be finished soon")
        return True

    # set task priority
    @check_task_owner
    def set_priority(self, taskID, priority):

        tmp_log = PLogger.getPandaLogger()
        status, output = Client.changeTaskPriority(taskID, priority, self.verbose)
        # communication error, which the request itself has already logged
        if status != 0 or not isinstance(output, dict):
            tmp_log.error(f"Failed to set the priority of jediTaskID={taskID} due to a communication error")
            return False
        if not output.get("success"):
            tmp_log.error(output.get("message"))
            tmp_log.error(f"Failed to set the priority of jediTaskID={taskID}")
            return False
        tmp_log.info(f"Done, the priority of jediTaskID={taskID} is set to {priority}")
        return True

    # set debug mode
    def debug(self, pandaID, modeOn):

        tmp_log = PLogger.getPandaLogger()
        # set
        status, output = Client.setDebugMode(pandaID, modeOn, self.verbose)
        if status != 0:
            tmp_log.error(output)
            tmp_log.error(f"Failed to set debug mode for {pandaID}")
            return

        tmp_log.info(output)
        return

    # retry
    @check_task_owner
    def retry(self, taskID, newOpts=None):

        tmp_log = PLogger.getPandaLogger()
        # set an empty map since mutable default value is used
        if newOpts is None:
            newOpts = {}
        else:
            newOpts = copy.deepcopy(newOpts)
        # warning for PQ
        site = newOpts.get("site", None)
        excludedSite = newOpts.get("excludedSite", None)
        PsubUtils.get_warning_for_pq(site, excludedSite, tmp_log)
        # for JEDI
        status, out = Client.retryTask(taskID, verbose=self.verbose, properErrorCode=True, newParams=newOpts)
        if status != 0:
            tmp_log.error(status)
            tmp_log.error(out)
            tmp_log.error(f"Failed to retry TaskID={taskID}")
            return False
        tmp_status, tmp_message = out
        if (tmp_status not in [0, True] and newOpts == {}) or (newOpts != {} and tmp_status != 3):
            tmp_log.error(tmp_message)
            tmp_log.error(f"Failed to retry TaskID={taskID}")
            return False
        tmp_log.info(tmp_message)
        return True

    # recover lost files
    @check_task_owner
    def recover_lost_files(self, taskID, test_mode=False):

        tmp_log = PLogger.getPandaLogger()
        # kill JEDI task
        tmp_log.info("Sending recovery request ...")
        status, output = Client.send_file_recovery_request(taskID, test_mode, self.verbose)
        # communication error
        if status != 0:
            tmp_log.error(output)
            tmp_log.error("Communication failure with the server")
            return False
        tmp_status, tmp_message = output
        if not tmp_status:
            tmp_log.error(tmp_message)
            tmp_log.error("request was not received")
            return False

        tmp_log.info(tmp_message)
        return True

    # get job metadata
    def getUserJobMetadata(self, taskID, output_filename):

        tmp_log = PLogger.getPandaLogger()
        # get metadata
        tmp_log.info("getting metadata")
        status, metadata = Client.getUserJobMetadata(taskID, verbose=self.verbose)
        if status != 0:
            tmp_log.error(metadata)
            tmp_log.error("Failed to get metadata")
            return False
        with open(output_filename, "w") as f:
            json.dump(metadata, f)
        tmp_log.info(f"dumped to {output_filename}")

        return True

    # get task specs of active tasks
    def get_active_tasks(self):
        """
        get all reachable task specs of the user
        """
        active_superstatus_str = "|".join(localSpecs.task_active_superstatus_list)
        data = _query_task_dicts(self, filters={"superStatus": active_superstatus_str})
        if data:
            taskspec_list = [localSpecs.LocalTaskSpec(task) for task in data]
            return taskspec_list
        return None

    # show status
    def show(
        self,
        some_ids=None,
        username=None,
        limit=1000,
        taskname=None,
        days=14,
        jeditaskid=None,
        reqid=None,
        status=None,
        superstatus=None,
        metadata=False,
        sync=False,
        format="standard",
    ):
        # user name
        if username is None:
            # if the task ID or task name are specified, ignore the username to avoid strange behaviour
            if not some_ids and not taskname and not jeditaskid:
                username = self.username

        # shortcut of jeditaskid and reqid
        if isinstance(some_ids, int):
            if is_reqid(some_ids):
                reqid = str(some_ids)
            else:
                jeditaskid = str(some_ids)
        elif isinstance(some_ids, (list, tuple)) and some_ids:
            first_id = some_ids[0]
            ids_str = "|".join([str(x) for x in some_ids])
            if first_id and isinstance(first_id, int) and is_reqid(first_id):
                reqid = ids_str
            else:
                jeditaskid = ids_str
        elif some_ids == "run":
            superstatus = "|".join(localSpecs.task_active_superstatus_list)
        elif some_ids == "fin":
            superstatus = "|".join(localSpecs.task_final_superstatus_list)
        # print
        if format != "json":
            sys.stderr.write(
                f"Showing only max {limit} tasks in last {days} days. One can set days=N to see tasks in last N days, and limit=M to see at most M latest tasks \n"
            )
        # build server-side filters (keys are JediTaskSpec attribute names)
        filters = {}
        # userName is scoped to the authenticated user by default; only set it to query another user
        if username is not None and username != self.username:
            filters["userName"] = username
        if reqid:
            filters["reqID"] = reqid
        if jeditaskid:
            filters["jediTaskID"] = jeditaskid
        if status:
            filters["status"] = status
        if superstatus:
            filters["superStatus"] = superstatus
        if taskname:
            filters["taskName"] = taskname
        # time window from days (None means no time-window cap)
        if days is not None:
            since = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(time.time() - days * 86400))
        else:
            since = None
        # query
        data = _query_task_dicts(self, filters=filters, since=since, n_tasks=limit)
        # print tasks
        _tmp_tasks = localSpecs.LocalTaskSpec
        if format == "json":
            return data
        if format == "plain":
            for task in data:
                localSpecs.LocalTaskSpec(task).print_plain()
        elif format == "long":
            table = _tmp_tasks.make_table_long()
            for task in data:
                localSpecs.LocalTaskSpec(task).add_row_long(table)
            localSpecs._console.print(table)
        else:
            table = _tmp_tasks.make_table_standard()
            for task in data:
                localSpecs.LocalTaskSpec(task).add_row_standard(table)
            localSpecs._console.print(table)

    # execute workflow command
    def execute_workflow_command(self, command_name, request_id):
        tmp_log = PLogger.getPandaLogger()
        tmp_log.info(f"executing {command_name}")
        status, output = Client.call_idds_user_workflow_command(command_name, {"request_id": request_id}, self.verbose)
        if status != 0:
            tmp_log.error(output)
            tmp_log.error(f"Failed to execute {command_name}")
            return False, None
        if not output[0]:
            tmp_log.error(output[-1])
            tmp_log.error(f"Failed to execute {command_name}")
            return False, None
        return True, output[-1]

    # get a native workflow
    def get_native_workflow(self, workflow_id):
        """Fetch a PanDA native workflow whole: its status, its steps with their relations and
        progress, and its data. Distinct from the workflow commands above, which act on an iDDS
        request_id; this takes a native workflow_id and goes to the PanDA server directly.
        """
        tmp_log = PLogger.getPandaLogger()
        status, output = Client.get_workflow_details(workflow_id, verbose=self.verbose)
        # communication error
        if status != 0:
            tmp_log.error(output)
            tmp_log.error(f"Failed to get workflow_id={workflow_id}")
            return None
        tmp_status, tmp_message = output
        if not tmp_status:
            tmp_log.error(tmp_message)
            tmp_log.error(f"Failed to get workflow_id={workflow_id}")
            return None
        return tmp_message

    # show a native workflow
    def show_native_workflow(self, workflow_id, format="standard", show_data=False):
        """Fetch a native workflow and print it. get_native_workflow returns the same data
        unrendered, for a caller that wants to work with it rather than read it. The json format
        is the server's answer verbatim, so it always carries the data whatever show_data says.
        """
        workflow_dict = self.get_native_workflow(workflow_id)
        if not workflow_dict:
            return
        spec = localSpecs.LocalNativeWorkflowSpec(workflow_dict)
        if format == "json":
            spec.print_json()
        elif format == "plain":
            spec.print_plain(show_data=show_data)
        else:
            spec.print_standard(long=(format == "long"), show_data=show_data)

    # set secret
    def set_secret(self, key, value, is_file=False):

        tmp_log = PLogger.getPandaLogger()
        if is_file:
            with open(value, "rb") as f:
                value = base64.b64encode(f.read()).decode()
            # add prefix
            key = f"___file___:{format(key)}"
        size_limit = 1000
        if value and len(value) > size_limit * 1024:
            tmp_log.error(f"The value length exceeds the limit ({size_limit} kB)")
            return False
        status, output = Client.set_user_secret(key, value, verbose=self.verbose)
        if status != 0:
            tmp_log.error(output)
            tmp_log.error("Failed to set secret")
            return False
        status, msg = output
        if status:
            tmp_log.info(msg or "Secret set successfully")
        else:
            tmp_log.error(msg or "Failed to set secret")

        return status

    # list secrets
    def list_secrets(self, full=False):

        tmp_log = PLogger.getPandaLogger()
        status, output = Client.get_user_secrets(verbose=self.verbose)
        if status != 0:
            tmp_log.error(output)
            tmp_log.error("Failed to get secrets")
            return False
        status, data = output
        if status:
            if data:
                prefix = "^___[a-z]+___:"
                max_len = 50
                t = Table(box=box.SIMPLE_HEAD, show_header=True, header_style="bold")
                t.add_column("Key")
                t.add_column("Value")
                for k in sorted(data):
                    value = data[k]
                    clean_key = re.sub(prefix, "", k)
                    if not full and len(value) > max_len:
                        value = f"{value[:max_len]}..."
                    t.add_row(clean_key, value)
                localSpecs._console.print(t)
            else:
                localSpecs._console.print("No secrets")
        else:
            tmp_log.error(data)

        return status

    # pause
    def pause(self, task_id):

        tmp_log = PLogger.getPandaLogger()
        # pause JEDI task
        tmp_log.info("Sending pause command ...")
        status, output = Client.pauseTask(task_id, self.verbose)
        # communication error
        if status != 0:
            tmp_log.error(output)
            tmp_log.error(f"Failed to pause jediTaskID={task_id}")
            return False
        tmp_status, tmp_message = output
        if tmp_status != 0:
            print(tmp_status)
            tmp_log.error(tmp_message)
            tmp_log.error(f"Failed to pause jediTaskID={task_id}")
            return False
        tmp_log.info(tmp_message)

        tmp_log.info("Done")
        return True

    # resume
    def resume(self, task_id):

        tmp_log = PLogger.getPandaLogger()
        # pause JEDI task
        tmp_log.info("Sending resume command ...")
        status, output = Client.resumeTask(task_id, self.verbose)
        # communication error
        if status != 0:
            tmp_log.error(output)
            tmp_log.error(f"Failed to resume jediTaskID={task_id}")
            return False
        tmp_status, tmp_message = output
        if tmp_status != 0:
            tmp_log.error(tmp_message)
            tmp_log.error(f"Failed to resume jediTaskID={task_id}")
            return False
        tmp_log.info(tmp_message)

        tmp_log.info("Done")
        return True

    # generate_credential
    def generate_credential(self):
        return PsubUtils.check_proxy(self.verbose, None, generate_new=True)

    # reload input and then retry the task
    def reload_input(self, task_id):

        tmp_log = PLogger.getPandaLogger()
        # set
        status, output = Client.reload_input(task_id, self.verbose)
        if status != 0:
            tmp_log.error(output)
            tmp_log.error(f"Failed to reload input {task_id}")
            return False
        if not output[0]:
            tmp_log.error(output[-1])
            tmp_log.error(f"Failed to reload input {task_id}")
            return False

        tmp_log.info(f"command is registered for task {task_id} and will be executed in a few minutes")
        return True
