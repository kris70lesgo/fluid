/*
  Copyright 2026 The Fluid Authors.

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

package engine

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/fluid-cloudnative/fluid/api/v1alpha1"
	"github.com/fluid-cloudnative/fluid/pkg/common"
	"github.com/fluid-cloudnative/fluid/pkg/dataflow"
	cdataload "github.com/fluid-cloudnative/fluid/pkg/dataload"
	"github.com/fluid-cloudnative/fluid/pkg/dataoperation"
	fluiderrors "github.com/fluid-cloudnative/fluid/pkg/errors"
	cruntime "github.com/fluid-cloudnative/fluid/pkg/runtime"
	"github.com/fluid-cloudnative/fluid/pkg/utils"
	"github.com/fluid-cloudnative/fluid/pkg/utils/transformer"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (e *CacheEngine) generateDataLoadValueFile(ctx cruntime.ReconcileRequestContext, object client.Object) (string, error) {
	dataload, ok := object.(*v1alpha1.DataLoad)
	if !ok {
		return "", fmt.Errorf("object %v is not a DataLoad", object)
	}

	targetDataset, err := utils.GetDataset(ctx.Client, dataload.Spec.Dataset.Name, dataload.Spec.Dataset.Namespace)
	if err != nil {
		return "", err
	}

	runtime, err := e.getRuntime()
	if err != nil {
		return "", err
	}

	// Data operations run in the dataset controller, which only reads the snapshot the runtime
	// controller binds the runtime to.
	runtimeClass, err := e.getBoundRuntimeClassReadOnly(ctx, runtime)
	if err != nil {
		return "", err
	}

	dataLoadValue, err := e.genDataLoadValue(ctx, targetDataset, runtime, runtimeClass, dataload)
	if err != nil {
		return "", err
	}

	data, err := yaml.Marshal(dataLoadValue)
	if err != nil {
		return "", err
	}

	return utils.WriteTempFile(fmt.Sprintf("%s-%s-loader-values.yaml", dataload.Namespace, dataload.Name), data)
}

func (e *CacheEngine) genDataLoadValue(ctx cruntime.ReconcileRequestContext, targetDataset *v1alpha1.Dataset, runtime *v1alpha1.CacheRuntime,
	runtimeClass *v1alpha1.CacheRuntimeClass, dataload *v1alpha1.DataLoad) (value *cdataload.DataLoadValue, err error) {

	// check runtime class defines the DataLoad or not.
	opSpec := findDataOperationSpec(runtimeClass.DataOperationSpecs, dataoperation.DataLoadType)
	if opSpec == nil {
		return nil, fluiderrors.NewNotSupported(
			schema.GroupResource{
				Group:    runtime.GetObjectKind().GroupVersionKind().Group,
				Resource: runtime.GetObjectKind().GroupVersionKind().Kind,
			}, "CacheRuntime["+e.name+"]")
	}

	// get image pull secrets from runtime class worker pod template
	var imagePullSecrets []corev1.LocalObjectReference
	if runtimeClass.Topology != nil && runtimeClass.Topology.Worker != nil {
		imagePullSecrets = runtimeClass.Topology.Worker.Template.Spec.ImagePullSecrets
	}

	dataloadInfo := cdataload.DataLoadInfo{
		BackoffLimit:     3,
		TargetDataset:    dataload.Spec.Dataset.Name,
		LoadMetadata:     dataload.Spec.LoadMetadata,
		Labels:           dataload.Spec.PodMetadata.Labels,
		Annotations:      dataflow.InjectAffinityAnnotation(dataload.Annotations, dataload.Spec.PodMetadata.Annotations),
		ImagePullSecrets: imagePullSecrets,
		Policy:           string(dataload.Spec.Policy),
		Schedule:         dataload.Spec.Schedule,
		Resources:        dataload.Spec.Resources,
	}

	dataloadInfo.Command = opSpec.Command
	dataloadInfo.Args = opSpec.Args
	var podTemplate *corev1.PodTemplateSpec
	if opSpec.Template != nil {
		podTemplate = opSpec.Template.DeepCopy()
		if len(podTemplate.Spec.Containers) == 0 {
			podTemplate.Spec.Containers = []corev1.Container{{Name: "dataloader"}}
		}
		main := &podTemplate.Spec.Containers[0]
		if opSpec.Command != nil {
			main.Command = opSpec.Command
		}
		if opSpec.Args != nil {
			main.Args = opSpec.Args
		}
		dataloadInfo.Command = main.Command
		dataloadInfo.Args = main.Args
	}
	if podTemplate == nil && len(dataloadInfo.Command) == 0 && len(dataloadInfo.Args) == 0 {
		ctx.Recorder.Eventf(dataload, corev1.EventTypeWarning, common.DataOperationExecutionFailed, "dataLoad command and args defined in cache runtime class can not be both empty")
		return nil, errors.New("dataLoad command and args defined in cache runtime class can not be both empty")
	}

	// The operation image takes precedence over the template and worker images.
	dataloadInfo.Image = opSpec.Image
	if dataloadInfo.Image == "" && podTemplate != nil {
		dataloadInfo.Image = podTemplate.Spec.Containers[0].Image
	}
	if len(dataloadInfo.Image) == 0 {
		if runtimeClass.Topology == nil {
			return nil, fmt.Errorf("no image for runtime, name: %s, namespace: %s", runtime.Name, runtime.Namespace)
		}
		dataloadInfo.Image, err = e.getDataOperationImage(runtime, runtimeClass)
		if err != nil {
			return nil, err
		}
	}

	// pod affinity
	if dataload.Spec.Affinity != nil {
		dataloadInfo.Affinity = dataload.Spec.Affinity
	}

	// inject the node affinity by previous operation pod.
	dataloadInfo.Affinity, err = dataflow.InjectAffinityByRunAfterOp(e.Client, dataload.Spec.RunAfter, dataload.Namespace, dataloadInfo.Affinity)
	if err != nil {
		return nil, err
	}

	// node selector
	if dataload.Spec.NodeSelector != nil {
		dataloadInfo.NodeSelector = dataload.Spec.NodeSelector
	}

	// pod tolerations
	if len(dataload.Spec.Tolerations) > 0 {
		dataloadInfo.Tolerations = dataload.Spec.Tolerations
	}

	// scheduler name
	if len(dataload.Spec.SchedulerName) > 0 {
		dataloadInfo.SchedulerName = dataload.Spec.SchedulerName
	}

	var targetPaths []cdataload.TargetPath
	for _, target := range dataload.Spec.Target {
		targetPaths = append(targetPaths, cdataload.TargetPath{
			Path:     target.Path,
			Replicas: target.Replicas,
			// currently we don't support the FluidNative field.
		})
	}
	dataloadInfo.TargetPaths = targetPaths

	// injected envs
	dataloadInfo.Envs = []cdataload.Env{
		{
			Name:  "FLUID_RUNTIME_CONFIG_PATH",
			Value: e.getRuntimeConfigPath(),
		},
		// FLUID_DATALOAD_DATA_PATH and FLUID_DATALOAD_PATH_REPLICAS is generated and set in the helm job yaml.
	}

	commonConfig, err := e.transformComponentCommonConfig(runtime, runtimeClass)
	if err != nil {
		return nil, err
	}
	podSpec := corev1.PodSpec{Containers: []corev1.Container{{Name: "dataloader"}}}
	if podTemplate != nil {
		podSpec = podTemplate.Spec
	}
	component := &v1alpha1.RuntimeComponentDefinition{Dependencies: opSpec.Dependencies}
	if err := e.transformVolumes(nil, nil, targetDataset, component, commonConfig, false, &podSpec); err != nil {
		return nil, err
	}
	dataloadInfo.Volumes = podSpec.Volumes
	dataloadInfo.VolumeMounts = podSpec.Containers[0].VolumeMounts
	if podTemplate != nil {
		main := &podSpec.Containers[0]
		if main.Name == "" {
			main.Name = "dataloader"
		}
		main.Image = dataloadInfo.Image
		if main.ImagePullPolicy == "" {
			main.ImagePullPolicy = corev1.PullIfNotPresent
		}
		main.Resources = mergeResourceRequirements(main.Resources, dataloadInfo.Resources)
		e.setDataLoadEnv(main, dataloadInfo)
		if len(podSpec.InitContainers) > 0 {
			setContainerEnv(&podSpec.InitContainers[0], e.dataLoadRuntimeEnv())
		}
		podSpec.RestartPolicy = corev1.RestartPolicyNever
		podSpec.ImagePullSecrets = appendMissingImagePullSecrets(podSpec.ImagePullSecrets, dataloadInfo.ImagePullSecrets)
		if dataloadInfo.Affinity != nil {
			podSpec.Affinity = dataloadInfo.Affinity
		}
		podSpec.NodeSelector = utils.UnionMapsWithOverride(podSpec.NodeSelector, dataloadInfo.NodeSelector)
		podSpec.Tolerations = append(podSpec.Tolerations, dataloadInfo.Tolerations...)
		if dataloadInfo.SchedulerName != "" {
			podSpec.SchedulerName = dataloadInfo.SchedulerName
		}
		dataloadInfo.Labels = utils.UnionMapsWithOverride(podTemplate.Labels, dataloadInfo.Labels)
		dataloadInfo.Annotations = utils.UnionMapsWithOverride(podTemplate.Annotations, dataloadInfo.Annotations)
		podTemplate.Spec = podSpec
		dataloadInfo.PodTemplate = podTemplate
	}

	dataLoadValue := &cdataload.DataLoadValue{
		Name:           dataload.Name,
		OwnerDatasetId: utils.GetDatasetId(targetDataset.Namespace, targetDataset.Name, string(targetDataset.UID)),
		DataLoadInfo:   dataloadInfo,
		Owner:          transformer.GenerateOwnerReferenceFromObject(dataload),
	}

	return dataLoadValue, nil
}

// setDataLoadEnv supplies the same environment as the DataLoad chart's default pod.
func (e *CacheEngine) setDataLoadEnv(container *corev1.Container, info cdataload.DataLoadInfo) {
	var paths, replicas []string
	for _, target := range info.TargetPaths {
		paths = append(paths, target.Path)
		replica := target.Replicas
		if replica == 0 {
			replica = 1
		}
		replicas = append(replicas, strconv.FormatInt(int64(replica), 10))
	}
	vars := []corev1.EnvVar{
		{Name: "FLUID_DATALOAD_METADATA", Value: strconv.FormatBool(info.LoadMetadata)},
		{Name: "FLUID_DATALOAD_DATA_PATH", Value: strings.Join(strings.Fields(strings.Join(paths, ":")), "")},
		{Name: "FLUID_DATALOAD_PATH_REPLICAS", Value: strings.Join(replicas, ":")},
	}
	for _, env := range info.Envs {
		vars = append(vars, corev1.EnvVar{Name: env.Name, Value: env.Value})
	}
	vars = append(vars, e.dataLoadRuntimeEnv()...)
	setContainerEnv(container, vars)
}

func (e *CacheEngine) dataLoadRuntimeEnv() []corev1.EnvVar {
	return []corev1.EnvVar{
		{Name: "FLUID_DATASET_NAME", Value: e.name},
		{Name: "FLUID_DATASET_NAMESPACE", Value: e.namespace},
		{Name: "FLUID_RUNTIME_CONFIG_PATH", Value: e.getRuntimeConfigPath()},
		{Name: "FLUID_RUNTIME_MOUNT_PATH", Value: e.getFuseMountPoint()},
	}
}

func setContainerEnv(container *corev1.Container, vars []corev1.EnvVar) {
	for _, env := range vars {
		found := false
		for i := range container.Env {
			if container.Env[i].Name == env.Name {
				container.Env[i] = env
				found = true
				break
			}
		}
		if !found {
			container.Env = append(container.Env, env)
		}
	}
}
